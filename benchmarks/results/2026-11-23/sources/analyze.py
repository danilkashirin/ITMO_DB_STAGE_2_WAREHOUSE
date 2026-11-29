"""Summaries and paired bootstrap intervals from the retained measurement rounds."""

import argparse
import csv
import json
from pathlib import Path
import random
import statistics as st


def percentile(values, p):
    ordered = sorted(values)
    index = (len(ordered) - 1) * p
    low = int(index)
    high = min(low + 1, len(ordered) - 1)
    return ordered[low] + (ordered[high] - ordered[low]) * (index - low)


def write_csv(path, rows):
    with Path(path).open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def analyze(directory, seed, resamples=5000):
    with (directory / "raw.csv").open() as source:
        measured = [row for row in csv.DictReader(source) if row["phase"] == "measure"]
    groups = {}
    for row in measured:
        if row["status"] != "SUCCEEDED":
            raise RuntimeError("Failed measurements cannot be silently omitted")
        groups.setdefault(row["variant"], {})[int(row["round"])] = float(row["client_ms"])
    rng = random.Random(seed)
    summaries = []
    for variant, rounds in sorted(groups.items()):
        values = list(rounds.values())
        draws = [st.median(rng.choices(values, k=len(values))) for _ in range(resamples)]
        median = st.median(values)
        mean = st.mean(values)
        sd = st.stdev(values)
        summaries.append(dict(variant=variant, task=variant[:2], n=len(values),
            median_ms=median, mean_ms=mean, stdev_ms=sd, cv_pct=100 * sd / mean,
            q25_ms=percentile(values, .25), q75_ms=percentile(values, .75),
            min_ms=min(values), max_ms=max(values),
            median_ci_low_ms=percentile(draws, .025), median_ci_high_ms=percentile(draws, .975)))
    speedups = []
    for task in ("08", "09", "11"):
        pg = groups[task + "_postgres"]
        for engine in ("clickhouse_facts", "clickhouse_mart"):
            variant = task + "_" + engine
            if variant not in groups:
                continue
            other = groups[variant]
            if pg.keys() != other.keys():
                raise RuntimeError("Paired rounds differ")
            ids = sorted(pg)
            draws = []
            for _ in range(resamples):
                selected = rng.choices(ids, k=len(ids))
                draws.append(st.median(pg[i] for i in selected) / st.median(other[i] for i in selected))
            speedups.append(dict(task=task, baseline=task + "_postgres", variant=variant,
                speedup=st.median(pg.values()) / st.median(other.values()),
                ci_low=percentile(draws, .025), ci_high=percentile(draws, .975)))
    write_csv(directory / "summary.csv", summaries)
    write_csv(directory / "speedups.csv", speedups)
    (directory / "summary.json").write_text(json.dumps(dict(summary=summaries, speedups=speedups,
        bootstrap_resamples=resamples, confidence=.95, seed=seed), ensure_ascii=False, indent=2))
    return summaries, speedups


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    metadata = json.loads((args.directory / "metadata.json").read_text())
    analyze(args.directory, metadata["seed"], metadata["bootstrap_resamples"])
