#!/usr/bin/env python3
"""Compare the saved OLTP/DWH/mart SQL on an identical, verified data cohort."""

import argparse
from contextlib import contextmanager
import csv
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation, getcontext
import hashlib
import http.client
import importlib.metadata
import json
import logging
import os
from pathlib import Path
import platform
import random
import shutil
import signal
import subprocess
import sys
import time
from urllib.parse import urlencode, urlsplit
import uuid

import psycopg
from psycopg.rows import dict_row

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "etl"))
from source import connect, coordinator, GENERATOR_LOCK, TABLES
from storage import ClickHouse, encode
from analyze import analyze

getcontext().prec = 50
LOG = logging.getLogger("benchmark")
SQL = Path(__file__).resolve().parent / "sql"
VARIANTS = ("08_postgres", "08_clickhouse_facts", "08_clickhouse_mart", "09_postgres",
            "09_clickhouse_facts", "11_postgres", "11_clickhouse_facts", "11_clickhouse_mart")
CONTAINERS = ("itmo-warehouse-stage2-postgres-1", "itmo-warehouse-stage2-analytics-clickhouse-1")
CH_SETTINGS = dict(max_threads=2, max_memory_usage=536870912, use_query_cache=0,
    use_query_condition_cache=0, compile_expressions=0, compile_aggregate_expressions=0,
    compile_sort_description=0, join_use_nulls=1, wait_end_of_query=1,
    date_time_output_format="iso", output_format_json_quote_64bit_integers=0)


def save(path, value):
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str))
    temporary.replace(path)


def command(*args):
    result = subprocess.run(args, capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError(result.stderr.strip())
    return result.stdout.strip()


def limits():
    template = ('{"name":{{json .Name}},"id":{{json .Id}},"memory":{{.HostConfig.Memory}},'
                '"memory_swap":{{.HostConfig.MemorySwap}},"nano_cpus":{{.HostConfig.NanoCpus}},'
                '"cpu_period":{{.HostConfig.CpuPeriod}},"cpu_quota":{{.HostConfig.CpuQuota}}}')
    return [json.loads(line) for line in command("docker", "inspect", "--format", template, *CONTAINERS).splitlines()]


@contextmanager
def equal_limits(directory, metadata):
    original = limits()
    cpu_profiles = {(r["nano_cpus"], r["cpu_period"], r["cpu_quota"]) for r in original}
    if len(cpu_profiles) != 1:
        raise RuntimeError("Container CPU budgets differ; align them before benchmarking")
    metadata["original_limits"] = original
    metadata["limits_restored"] = False
    save(directory / "metadata.json", metadata)
    try:
        for row in original:
            command("docker", "update", "--memory", "2147483648",
                    "--memory-swap", "2147483648", row["name"].lstrip("/"))
        metadata["benchmark_limits"] = limits()
        save(directory / "metadata.json", metadata)
        yield
    finally:
        failures = []
        for row in original:
            try:
                command("docker", "update", "--memory", str(row["memory"]), "--memory-swap", str(row["memory_swap"]),
                        row["name"].lstrip("/"))
            except Exception as exc:
                failures.append(str(exc))
        metadata["restored_limits"] = limits()
        metadata["limits_restored"] = metadata["restored_limits"] == original
        save(directory / "metadata.json", metadata)
        if failures or not metadata["limits_restored"]:
            raise RuntimeError("Could not restore container limits: " + "; ".join(failures))


class HTTP:
    def __init__(self, config):
        self.config = config
        self.address = urlsplit(config.url)
        self.connection = None
        self.last_used = 0

    def ready(self):
        # Reconnect stale keep-alive sockets outside the measured interval.
        if self.connection is None or self.connection.sock is None or time.monotonic() - self.last_used > 1:
            self.close()
            cls = http.client.HTTPSConnection if self.address.scheme == "https" else http.client.HTTPConnection
            self.connection = cls(self.address.hostname, self.address.port, timeout=180)
            self.connection.connect()

    def execute(self, sql, query_id):
        self.ready()
        params = dict(CH_SETTINGS, query_id=query_id)
        start = time.perf_counter_ns()
        self.connection.request("POST", "/?" + urlencode(params),
            body=(sql + " FORMAT JSON").encode(), headers={"Authorization": self.config.authorization,
                "Content-Type": "text/plain; charset=utf-8", "Connection": "keep-alive"})
        response = self.connection.getresponse()
        raw = response.read()
        if response.status != 200:
            raise RuntimeError(raw.decode(errors="replace")[:4000])
        payload = json.loads(raw, parse_float=Decimal)
        elapsed = (time.perf_counter_ns() - start) / 1e6
        self.last_used = time.monotonic()
        return payload["data"], elapsed, payload.get("statistics", {})

    def close(self):
        if self.connection:
            self.connection.close()
        self.connection = None


def normal(value):
    if value is None:
        return None
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, (int, float, Decimal)) or isinstance(value, str):
        try:
            numeric = Decimal(str(value))
            if numeric.is_finite():
                return format(numeric.quantize(Decimal(".000001")), "f")
        except InvalidOperation:
            pass
    return value


def result_digest(rows):
    serial = sorted(encode({key: normal(value) for key, value in sorted(row.items())}) for row in rows)
    return dict(rows=len(rows), sha256=hashlib.sha256("\n".join(serial).encode()).hexdigest())


def corpus_digest(rows, engine):
    count = checksum = 0
    for row in rows:
        row = dict(row)
        at = row["occurred_at"]
        if isinstance(at, str):
            at = datetime.fromisoformat(at.replace("Z", "+00:00"))
        row["occurred_at"] = at.astimezone(timezone.utc).isoformat(timespec="microseconds")
        digest = hashlib.sha256(encode({key: normal(value) for key, value in sorted(row.items())}).encode()).digest()
        checksum = (checksum + int.from_bytes(digest, "big")) % (1 << 256)
        count += 1
        if count % 250000 == 0:
            LOG.info("corpus engine=%s checked=%s", engine, count)
    return dict(rows=count, sha256_sum=f"{checksum:064x}")


def pg_execute(pg, sql):
    start = time.perf_counter_ns()
    with pg.cursor(row_factory=dict_row) as cursor:
        cursor.execute(sql, prepare=False)
        rows = cursor.fetchall()
    return rows, (time.perf_counter_ns() - start) / 1e6, {}


def schedule(rounds, rng):
    for block in range(0, rounds, len(VARIANTS)):
        order = list(VARIANTS)
        rng.shuffle(order)
        for offset in range(min(len(VARIANTS), rounds - block)):
            yield block + offset + 1, order[offset:] + order[:offset]


def capture_plans(pg, client, queries, directory, run_id):
    folder = directory / "plans"
    folder.mkdir()
    for name, sql in queries.items():
        if name.endswith("_postgres"):
            plan = pg.execute("EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) " + sql,
                              prepare=False).fetchone()[0]
            save(folder / (name + ".json"), plan)
        else:
            rows, _, _ = client.execute("EXPLAIN indexes=1, projections=1 " + sql, run_id + "_plan_" + name)
            (folder / (name + ".txt")).write_text("\n".join(str(next(iter(row.values()))) for row in rows))


def experiment(args, directory, metadata):
    config = ClickHouse()
    client = HTTP(config)
    queries = {name: (directory / "sources/sql" / (name + ".sql")).read_text().strip().removesuffix(";") for name in VARIANTS}
    try:
        with coordinator() as (control, source_name):
            for sql, params in (("SELECT pg_try_advisory_lock(%s)", (GENERATOR_LOCK,)),
                                ("SELECT pg_try_advisory_lock(hashtext('warehouse_seed_generator_v1'))", ())):
                if not control.execute(sql, params).fetchone()[0]:
                    raise RuntimeError("Stop the active generator before benchmarking")
            metadata["source_name"] = source_name
            # Refresh planner statistics once, before the read-only experiment.
            for table in TABLES:
                control.execute("ANALYZE warehouse." + table)
            metadata["analyzed_tables"] = list(TABLES)
            with connect() as pg:
                pg.prepare_threshold = None
                for setting in ("SET timezone='UTC'", "SET application_name='warehouse-benchmark'",
                                "SET statement_timeout='120s'", "SET work_mem='64MB'",
                                "SET max_parallel_workers_per_gather=1", "SET jit=off"):
                    pg.execute(setting)
                pg.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
                pg.read_only = True
                with pg.transaction():
                    metadata["postgres"] = pg.execute("SELECT version(), current_setting('work_mem'), "
                        "current_setting('shared_buffers'), current_setting('max_parallel_workers_per_gather'), "
                        "current_setting('jit'), pg_current_snapshot()::text").fetchone()
                    metadata["clickhouse"] = config.query("SELECT version() AS version")[0]
                    metadata["ch_settings"] = CH_SETTINGS
                    metadata["refresh_context"] = config.query("SELECT * FROM warehouse_etl.refresh_context FINAL")
                    if config.query("SELECT run_id FROM warehouse_etl.run_current WHERE status='RUNNING'"):
                        raise RuntimeError("An ETL run is active")
                    LOG.info("checking identical logical input cohort")
                    with pg.cursor(name="benchmark_corpus", row_factory=dict_row) as cursor:
                        cursor.itersize = 5000
                        cursor.execute((directory / "sources/sql/corpus_postgres.sql").read_text())
                        pg_input = corpus_digest(cursor, "postgres")
                    ch_input = corpus_digest(config.rows((directory / "sources/sql/corpus_clickhouse.sql").read_text().strip().removesuffix(";")), "clickhouse")
                    save(directory / "corpus.json", dict(postgres=pg_input, clickhouse=ch_input))
                    if pg_input != ch_input or pg_input["rows"] < 500000:
                        raise RuntimeError("Input corpus differs or is too small")
                    metadata["cohort"] = pg_input
                    references = {}
                    equality = []
                    for name, sql in queries.items():
                        rows, _, _ = pg_execute(pg, sql) if name.endswith("_postgres") else client.execute(sql, metadata["run_id"] + "_validate_" + name)
                        fingerprint = result_digest(rows)
                        task = name[:2]
                        if task not in references:
                            references[task] = fingerprint
                            (directory / ("baseline_" + task + ".jsonl")).write_text("\n".join(encode(row) for row in rows) + "\n")
                        if fingerprint != references[task]:
                            (directory / ("mismatch_" + name + ".jsonl")).write_text("\n".join(encode(row) for row in rows))
                            raise RuntimeError("Query results differ: " + name)
                        equality.append(dict(variant=name, **fingerprint))
                        LOG.info("validated variant=%s rows=%s", name, len(rows))
                    save(directory / "equality.json", equality)
                    LOG.info("capturing plans outside timed rounds")
                    capture_plans(pg, client, queries, directory, metadata["run_id"])
                    fields = ["run_id", "query_id", "phase", "round", "position", "variant", "status", "client_ms", "rows",
                              "result_sha256", "ch_server_ms", "ch_rows_read", "ch_bytes_read", "error"]
                    with (directory / "raw.csv").open("w", newline="", encoding="utf-8") as output:
                        writer = csv.DictWriter(output, fieldnames=fields)
                        writer.writeheader()
                        for phase, rounds in (("warmup", args.warmup), ("measure", args.repetitions)):
                            rng = random.Random(str(args.seed) + ":" + phase)
                            for round_no, order in schedule(rounds, rng):
                                for position, name in enumerate(order, 1):
                                    query_id = f"{metadata['run_id']}_{phase}_{round_no}_{name}"
                                    record = dict(run_id=metadata["run_id"], query_id=query_id if not name.endswith("_postgres") else "",
                                        phase=phase, round=round_no, position=position, variant=name)
                                    try:
                                        rows, elapsed, stats = pg_execute(pg, queries[name]) if name.endswith("_postgres") else client.execute(
                                            queries[name], query_id)
                                        fingerprint = result_digest(rows)
                                        if fingerprint != references[name[:2]]:
                                            raise RuntimeError("Result changed during measurement: " + name)
                                        record.update(status="SUCCEEDED", client_ms=elapsed, rows=len(rows),
                                            result_sha256=fingerprint["sha256"],
                                            ch_server_ms=float(stats["elapsed"]) * 1000 if stats else "",
                                            ch_rows_read=stats.get("rows_read", ""), ch_bytes_read=stats.get("bytes_read", ""), error="")
                                    except Exception as exc:
                                        record.update(status="FAILED", error=str(exc))
                                        writer.writerow(record)
                                        output.flush()
                                        raise
                                    writer.writerow(record)
                                    output.flush()
                                LOG.info("phase=%s round=%s/%s completed=%s", phase, round_no, rounds, len(order))
                    if config.query("SELECT * FROM warehouse_etl.refresh_context FINAL") != metadata["refresh_context"]:
                        raise RuntimeError("Refresh context changed")
                    save(directory / "metadata.json", metadata)
    finally:
        client.close()


def positive(value):
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError("Use a positive integer")
    return number


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warmup", type=positive, default=5)
    parser.add_argument("--repetitions", type=positive, default=24)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.repetitions < 2:
        parser.error("At least two measured repetitions are required")
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ_") + uuid.uuid4().hex[:8]
    directory = args.output or Path(__file__).resolve().parent / "results" / run_id
    directory.mkdir(parents=True, exist_ok=False)
    logging.Formatter.converter = time.gmtime
    logging.basicConfig(level=logging.INFO, format="%(asctime)sZ %(levelname)s %(message)s",
        handlers=[logging.StreamHandler(), logging.FileHandler(directory / "run.log", encoding="utf-8")])
    sources = directory / "sources"
    shutil.copytree(SQL, sources / "sql")
    for name in ("run.py", "analyze.py", "plot.py", "pyproject.toml", "uv.lock"):
        shutil.copy(Path(__file__).resolve().parent / name, sources / name)
    metadata = dict(run_id=run_id, status="RUNNING", started_at=datetime.now(timezone.utc).isoformat(),
        warmup=args.warmup, repetitions=args.repetitions, seed=args.seed, concurrency=1,
        platform=platform.platform(), architecture=platform.machine(), python=sys.version,
        docker_context=command("docker", "context", "show"),
        docker_info=json.loads(command("docker", "info", "--format", '{"cpus":{{.NCPU}},"memory":{{.MemTotal}},"arch":{{json .Architecture}}}')),
        versions={name: importlib.metadata.version(name) for name in ("psycopg", "matplotlib", "numpy")},
        sql_sha256={p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in (sources / "sql").glob("*.sql")},
        metric="client latency: execute + fully fetch/decode; connection setup and fingerprint checks excluded",
        rounding="numeric query output normalized to 6 decimal places for equality checks",
        cache_mode="warm data caches; result/condition caches and JIT compilation disabled",
        bootstrap_resamples=5000)
    def stop(signum, frame):
        raise InterruptedError(f"Received signal {signum}")
    signal.signal(signal.SIGTERM, stop)
    LOG.info("run_id=%s output=%s", run_id, directory)
    try:
        with equal_limits(directory, metadata):
            experiment(args, directory, metadata)
        summaries, speedups = analyze(directory, args.seed)
        from plot import plot
        plot(directory)
        metadata.update(status="SUCCEEDED", finished_at=datetime.now(timezone.utc).isoformat())
        save(directory / "metadata.json", metadata)
        LOG.info("completed variants=%s measured_repetitions=%s resources_restored=%s", len(summaries), args.repetitions, metadata["limits_restored"])
        print(directory)
        return 0
    except (Exception, KeyboardInterrupt) as exc:
        LOG.exception("Benchmark failed")
        metadata.update(status="FAILED", error=str(exc), finished_at=datetime.now(timezone.utc).isoformat())
        save(directory / "metadata.json", metadata)
        return 1


if __name__ == "__main__":
    sys.exit(main())
