"""One bounded UTC log file per command, linked to all processed batch IDs."""

from contextvars import ContextVar
from datetime import datetime, timedelta, timezone
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import time
import uuid

from storage import ROOT


CURRENT = ContextVar("etl_run", default=None)


def clock():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")


def bind_batch(batch_id):
    run = CURRENT.get()
    if run:
        run.bind(batch_id)


def read_input(batch_id, count):
    run=CURRENT.get()
    if run:
        run.inputs[int(batch_id)]=max(run.inputs.get(int(batch_id),0),int(count))


def loaded_rows(count):
    run=CURRENT.get()
    if run:run.loaded+=int(count)


def rejected_rows(batch_id,count):
    run=CURRENT.get()
    if run:run.rejected[int(batch_id)]=int(count)


def checkpoint():
    run=CURRENT.get()
    if run and run.ch:run.event("RUNNING")


class Labels(logging.Filter):
    def __init__(self, run):
        super().__init__()
        self.run = run

    def filter(self, record):
        record.run_id = self.run.run_id
        record.batch_id = self.run.batch_id if self.run.batch_id is not None else "-"
        return True


class Run:
    def __init__(self, command):
        self.command = command
        self.run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ_") + uuid.uuid4().hex[:8]
        self.started_at = clock()
        self.batch_id = None
        self.batch_ids = []
        self.event_no = 0
        self.inputs = {}
        self.loaded = 0
        self.rejected = {}
        self.ch = None
        self.closed = False
        root = Path(os.getenv("ETL_LOG_DIR", str(ROOT / "logs")))
        directory = root / datetime.now(timezone.utc).strftime("%Y-%m-%d")
        directory.mkdir(parents=True, exist_ok=True)
        prefix = "staging" if command in ("init", "extract", "verify", "recover", "cleanup") else "etl"
        self.path = (directory / f"{prefix}_{self.run_id}.log").resolve()
        formatter = logging.Formatter("%(asctime)sZ %(levelname)s run_id=%(run_id)s batch_id=%(batch_id)s %(message)s",
                                      datefmt="%Y-%m-%dT%H:%M:%S")
        formatter.converter = time.gmtime
        file = RotatingFileHandler(self.path, maxBytes=1048576, backupCount=1, encoding="utf-8")
        self.path.chmod(0o600)
        console = logging.StreamHandler()
        for handler in (file, console):
            handler.setFormatter(formatter)
            handler.addFilter(Labels(self))
        logging.basicConfig(level=logging.INFO, handlers=[file, console], force=True)
        self.token = CURRENT.set(self)
        # Only files owned by this naming convention are subject to retention.
        cutoff = (datetime.now(timezone.utc) - timedelta(days=30)).timestamp()
        for pattern in ("*/staging_*.log*", "*/etl_*.log*"):
            for path in root.glob(pattern):
                if path != self.path and path.is_file() and path.stat().st_mtime < cutoff:
                    path.unlink()
        logging.info("command=%s log_file=%s", command, self.path)

    def attach(self, ch):
        self.ch = ch
        self.event("RUNNING")

    def bind(self, batch_id):
        self.batch_id = int(batch_id)
        if self.batch_id not in self.batch_ids:
            self.batch_ids.append(self.batch_id)
        if self.ch:
            self.event("RUNNING")

    def event(self, status, error=""):
        self.event_no += 1
        self.ch.insert(f"{self.ch.etl}.run_log", [dict(
            run_id=self.run_id, event_no=self.event_no, command=self.command,
            batch_ids=self.batch_ids.copy(), started_at=self.started_at,
            finished_at=None if status == "RUNNING" else clock(),
            status=status, log_file=str(self.path), error_message=error[:2000],
            rows_read=sum(self.inputs.values()),rows_loaded=self.loaded,rows_rejected=sum(self.rejected.values()))])

    def recover_previous(self):
        # Called only while holding the ETL coordinator lock. A former owner
        # can no longer be running a protected command.
        from storage import literal
        rows=self.ch.query(f"SELECT * FROM {self.ch.etl}.run_current WHERE status='RUNNING' "
                           f"AND run_id!={literal(self.run_id)}")
        for row in rows:
            row.update(event_no=int(row["event_no"])+1,status="FAILED",finished_at=clock(),
                       error_message=f"Interrupted process or missing completion record; recovered by run_id={self.run_id}")
            self.ch.insert(f"{self.ch.etl}.run_log",[row])
            logging.warning("recovered_interrupted_run=%s batch_ids=%s",row["run_id"],row["batch_ids"])

    def finish(self, success, error=""):
        if self.closed:
            return
        self.closed=True
        status = "SUCCEEDED" if success else "FAILED"
        logging.info("command=%s status=%s batch_ids=%s rows_read=%s rows_loaded=%s rows_rejected=%s",
                     self.command,status,self.batch_ids,sum(self.inputs.values()),self.loaded,sum(self.rejected.values()))
        try:
            if self.ch:
                self.event(status, error)
        except Exception as exc:
            logging.exception("Cannot update run journal")
            if success:
                raise RuntimeError("Command completed but its run journal could not be finalized") from exc
        finally:
            CURRENT.reset(self.token)
