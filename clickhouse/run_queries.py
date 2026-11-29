#!/usr/bin/env python3
"""Run selected analytical SQL files; without names, run the whole catalog."""

import argparse
from contextlib import nullcontext
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "etl"))
from storage import ClickHouse, encode, json_value


def nonnegative(value):
    number = int(value)
    if number < 0:
        raise argparse.ArgumentTypeError("Use a nonnegative integer")
    return number


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("queries", nargs="*", help="SQL filenames from clickhouse/queries")
    parser.add_argument("--preview", type=nonnegative, default=0)
    parser.add_argument("--output", type=Path, help="New directory for complete JSON Lines results")
    args = parser.parse_args()
    directory = ROOT / "clickhouse/queries"
    paths = [directory / name for name in args.queries] if args.queries else sorted(directory.glob("*.sql"))
    for path in paths:
        if path.resolve().parent != directory.resolve() or path.suffix != ".sql" or not path.is_file():
            parser.error(f"Unknown catalog query: {path.name}")
    if args.output:
        args.output.mkdir(parents=True, exist_ok=False)
    ch = ClickHouse()
    summary = []
    for path in paths:
        partial = args.output / (path.stem + ".jsonl.partial") if args.output else None
        count = 0
        try:
            with partial.open("x", encoding="utf-8") if partial else nullcontext(None) as output:
                for row in ch.rows(path.read_text().strip().removesuffix(";")):
                    if output:
                        output.write(encode(row) + "\n")
                    if count < args.preview:
                        print(json.dumps(row, ensure_ascii=False, default=json_value))
                    count += 1
            if partial:
                partial.rename(partial.with_suffix(""))
            summary.append(dict(query=path.name, status="SUCCEEDED", rows=count))
            print(f"{path.name}: rows={count}", flush=True)
        except Exception as exc:
            summary.append(dict(query=path.name, status="FAILED", rows=count, error=str(exc)))
            print(f"{path.name}: FAILED: {exc}", file=sys.stderr, flush=True)
    if args.output:
        (args.output / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2))
    return int(any(row["status"] == "FAILED" for row in summary))


if __name__ == "__main__":
    sys.exit(main())
