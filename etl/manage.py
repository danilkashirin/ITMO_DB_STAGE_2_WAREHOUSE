"""Run warehouse ETL: extraction, validation, loading, marts and diagnostics."""

import argparse
from datetime import date, datetime, timedelta, timezone
import json
import logging
import signal
import sys

from source import TABLES, chunks, connect, coordinator, ensure_index, snapshot, source_name as identify_source
from storage import ClickHouse, Digest, encode, literal, json_value
from runlog import Run, bind_batch, read_input, checkpoint


LOG = logging.getLogger("warehouse_staging")


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")


def timestamp(value):
    return value.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")


def parse_time(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).replace(tzinfo=timezone.utc)


def recover(ch, source_name):
    stale = ch.query(f"SELECT * FROM {ch.etl}.batch_current "
                     f"WHERE source_name={literal(source_name)} AND status='EXTRACTING'")
    for state in stale:
        bind_batch(state["batch_id"])
        count = ch.query(f"SELECT count() AS n FROM {ch.staging}.source_rows "
                         f"WHERE batch_id={int(state['batch_id'])}")[0]["n"]
        ch.log(state, status="FAILED", finished_at=now(), rows_staged=int(count),
               error_message="Extraction interrupted before publishing a complete manifest")
        LOG.warning("Recovered interrupted batch %s as FAILED", state["batch_id"])
    return len(stale)


def extract(ch, control, source_name, mode, chunk_size):
    recover(ch, source_name)
    previous = ch.query(f"SELECT * FROM {ch.etl}.batch_current WHERE source_name={literal(source_name)} "
                        "AND status IN ('EXTRACTED', 'SUCCEEDED', 'CLEANED') ORDER BY batch_id DESC LIMIT 1")
    if mode == "initial" and previous:
        raise RuntimeError("Initial extract already exists; use verify --batch-id or incremental mode")
    if mode == "incremental" and not previous:
        raise RuntimeError("Incremental extraction requires a complete initial batch")
    mode = ("incremental" if previous else "initial") if mode == "auto" else mode
    lower = parse_time(previous[0]["upper_bound"]) - timedelta(seconds=1) if mode == "incremental" else None
    batch = int(ch.query(f"SELECT ifNull(max(batch_id), 0) + 1 AS id FROM {ch.etl}.batch_log")[0]["id"])
    bind_batch(batch)
    state = None
    try:
        with snapshot(control) as (conn, at, snapshot_id):
            if previous and at < parse_time(previous[0]["upper_bound"]):
                raise RuntimeError("Source clock is earlier than the previous extraction boundary")
            state = dict(batch_id=batch, event_no=0, source_name=source_name, mode=mode,
                         status="EXTRACTING", started_at=now(), finished_at=None,
                         lower_bound=None if lower is None else timestamp(lower), upper_bound=timestamp(at),
                         source_snapshot=snapshot_id, rows_read=0, rows_staged=0,
                         rows_loaded=0, rows_rejected=0, error_message="", manifest="{}")
            ch.log(state)
            manifest = {}
            for table, keys in TABLES.items():
                digest = Digest()
                for rows in chunks(conn, table, lower, at, chunk_size):
                    staged = []
                    for row in rows:
                        value = dict(batch_id=batch, source_table=table,
                            source_id=":".join(str(row[key]) for key in keys),
                            source_modified_at=timestamp(row["modified_at"] if "modified_at" in row else row["created_at"]),
                            extracted_at=timestamp(at), payload=encode(row))
                        digest.add(value)
                        staged.append(value)
                    state["rows_read"] += len(staged)
                    read_input(batch,state["rows_read"])
                    ch.insert(f"{ch.staging}.source_rows", staged)
                    state["rows_staged"] += len(staged)
                    if digest.rows % 100000 == 0:
                        LOG.info("batch=%s table=%s captured=%s", batch, table, digest.rows)
                manifest[table] = digest.result()
                ch.log(state, manifest=encode(manifest))
                checkpoint()
                LOG.info("batch=%s table=%s rows=%s", batch, table, digest.rows)
        # Source snapshot can close now: the exact captured data and manifest
        # are durable, but downstream visibility remains closed until verified.
        ch.verify(state)
        ch.log(state, status="EXTRACTED", finished_at=now())
        return state
    except BaseException as exc:
        if state is not None:
            try:
                count = ch.query(f"SELECT count() AS n FROM {ch.staging}.source_rows WHERE batch_id={batch}")[0]["n"]
                ch.log(state, status="FAILED", finished_at=now(), rows_staged=int(count),
                       error_message=f"{type(exc).__name__}: {str(exc)[:1800]}")
            except Exception:
                LOG.error("Could not record failure; next extract/recover will close batch %s", batch)
        raise


def cleanup(ch, source_name, days, apply):
    candidates = ch.query(f"SELECT * FROM {ch.etl}.batch_current WHERE source_name={literal(source_name)} "
                          f"AND status='SUCCEEDED' AND finished_at < now64(6) - INTERVAL {days} DAY "
                          "ORDER BY batch_id")
    if apply:
        for state in candidates:
            batch = int(state["batch_id"])
            bind_batch(batch)
            ch.execute(f"ALTER TABLE {ch.staging}.source_rows DELETE WHERE batch_id={batch} "
                       "SETTINGS mutations_sync=1")
            ch.execute(f"ALTER TABLE {ch.etl}.prepared_rows DELETE WHERE batch_id={batch} SETTINGS mutations_sync=1")
            ch.log(state, status="CLEANED")
    return {"applied": apply, "retention_days": days,
            "batch_ids": [int(state["batch_id"]) for state in candidates]}


def positive(value):
    try:
        number = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("Use a positive integer") from exc
    if not 0 < number < 2 ** 64:
        raise argparse.ArgumentTypeError("Use a positive UInt64 integer")
    return number


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("init")
    run = commands.add_parser("extract")
    run.add_argument("--mode", choices=("auto", "initial", "incremental"), default="auto")
    run.add_argument("--chunk-size", type=positive, default=5000)
    check = commands.add_parser("verify")
    check.add_argument("--batch-id", type=positive, required=True)
    show = commands.add_parser("status")
    show.add_argument("--batch-id", type=positive)
    commands.add_parser("recover")
    load_command=commands.add_parser("load")
    load_command.add_argument("--batch-id",type=positive)
    load_command.add_argument("--as-of",type=date.fromisoformat)
    all_command=commands.add_parser("run")
    all_command.add_argument("--no-extract",action="store_true")
    all_command.add_argument("--as-of",type=date.fromisoformat)
    errors=commands.add_parser("quarantine")
    errors.add_argument("--batch-id",type=positive)
    errors.add_argument("--error-code")
    errors.add_argument("--limit",type=positive,default=20)
    errors.add_argument("--export")
    runs=commands.add_parser("runs")
    runs.add_argument("--batch-id",type=positive)
    runs.add_argument("--run-id")
    clean = commands.add_parser("cleanup")
    clean.add_argument("--retention-days", type=positive, default=30)
    clean.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    execution=None if args.command in ("status","quarantine","runs") else Run(args.command)
    ch=None
    # Graceful termination logs FAILED; SIGKILL is handled by recovery next run.
    def interrupted(signum, frame):
        raise InterruptedError(f"Received signal {signum}")
    signal.signal(signal.SIGTERM, interrupted)
    try:
        ch = ClickHouse()
        if args.command=="quarantine":
            from pipeline import view_quarantine
            result=view_quarantine(ch,args.batch_id,args.error_code,args.limit,args.export)
            print(json.dumps(result,ensure_ascii=False,indent=2,default=json_value))
            return 0
        if args.command=="runs":
            where=[]
            if args.batch_id:where.append(f"has(batch_ids,{args.batch_id})")
            if args.run_id:where.append(f"run_id={literal(args.run_id)}")
            query=f"SELECT * FROM {ch.etl}.run_current"
            if where:query+=" WHERE "+" AND ".join(where)
            result=ch.query(query+" ORDER BY started_at DESC LIMIT 30")
            print(json.dumps(result,ensure_ascii=False,indent=2,default=json_value))
            return 0
        if args.command == "status":
            with connect() as control:
                name = identify_source(control)
            where = f"source_name={literal(name)}"
            if args.batch_id:
                where += f" AND batch_id={args.batch_id}"
            result = ch.query(f"SELECT * FROM {ch.etl}.batch_current WHERE {where} ORDER BY batch_id")
            print(json.dumps(result, ensure_ascii=False, indent=2))
            return 0
        with coordinator() as (control, source_name):
            if args.command == "init":
                from schema import initialize
                initialize(ch.command,ch.dwh,ch.etl,ch.staging)
                ensure_index(control)
            execution.attach(ch)
            execution.recover_previous()
            if args.command == "init":
                result = {"staging_database": ch.staging, "journal_database": ch.etl, "initialized": True}
            elif args.command == "extract":
                result = extract(ch, control, source_name, args.mode, args.chunk_size)
            elif args.command == "verify":
                bind_batch(args.batch_id)
                state = ch.current(args.batch_id)
                if state["source_name"] != source_name or state["status"] not in ("EXTRACTED", "SUCCEEDED"):
                    raise RuntimeError("Only a complete batch of this source can be reused")
                result = {"batch_id": args.batch_id, "verified": ch.verify(state)}
            elif args.command == "recover":
                result = {"recovered_batches": recover(ch, source_name)}
            elif args.command == "cleanup":
                result = cleanup(ch, source_name, args.retention_days, args.apply)
            elif args.command=="load":
                from pipeline import load
                result=load(ch,source_name,args.batch_id,args.as_of.isoformat() if args.as_of else None)
            elif args.command=="run":
                from pipeline import load
                result=[]
                while ch.query(f"SELECT batch_id FROM {ch.etl}.batch_current WHERE source_name={literal(source_name)} AND status='EXTRACTED' LIMIT 1"):
                    result.append(load(ch,source_name,as_of=args.as_of.isoformat() if args.as_of else None))
                if not args.no_extract:
                    extract(ch,control,source_name,"auto",5000)
                    result.append(load(ch,source_name,as_of=args.as_of.isoformat() if args.as_of else None))
            execution.finish(True)
        print(json.dumps(result, ensure_ascii=False, indent=2,default=json_value))
        return 0
    except (Exception, KeyboardInterrupt) as exc:
        LOG.exception("%s: %s", type(exc).__name__, exc)
        if execution:
            if execution.ch is None and ch is not None:
                try:execution.attach(ch)
                except Exception:pass
            execution.finish(False,f"{type(exc).__name__}: {exc}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
