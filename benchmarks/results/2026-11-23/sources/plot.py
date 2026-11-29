"""Render the measured distributions, paired speedups and all warm-up rounds."""

import argparse
import csv
import json
from pathlib import Path
import random

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

TASKS = {"08": "Выручка и нагрузка", "09": "Почасовой профиль", "11": "Исторические остатки"}
ENGINES = ("postgres", "clickhouse_facts", "clickhouse_mart")
LABELS = {"postgres": "PostgreSQL\nOLTP", "clickhouse_facts": "ClickHouse\nфакты", "clickhouse_mart": "ClickHouse\nвитрина"}
COLORS = {"postgres": "#64748b", "clickhouse_facts": "#2563eb", "clickhouse_mart": "#16a34a"}


def finish(figure, directory, name):
    figure.savefig(directory / (name + ".svg"), bbox_inches="tight")
    figure.savefig(directory / (name + ".png"), dpi=180, bbox_inches="tight")
    plt.close(figure)


def plot(directory):
    directory = Path(directory)
    output = directory / "charts"
    output.mkdir(exist_ok=True)
    metadata = json.loads((directory / "metadata.json").read_text())
    stats = json.loads((directory / "summary.json").read_text())
    with (directory / "raw.csv").open() as source:
        rows = list(csv.DictReader(source))
    rng = random.Random(metadata["seed"])
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10,
        "axes.spines.top": False, "axes.spines.right": False,
        "svg.fonttype": "none", "savefig.facecolor": "white"})
    figure, axes = plt.subplots(1, 3, figsize=(13, 4.6), layout="constrained")
    for ax, (task, title) in zip(axes, TASKS.items()):
        present = [engine for engine in ENGINES if any(r["variant"] == task + "_" + engine for r in rows)]
        for pos, engine in enumerate(present, 1):
            values = [float(r["client_ms"]) for r in rows if r["phase"] == "measure" and r["variant"] == task + "_" + engine]
            box = ax.boxplot([values], positions=[pos], widths=.5, patch_artist=True,
                showfliers=False, manage_ticks=False, medianprops={"color": "black", "linewidth": 1.8})
            box["boxes"][0].set(facecolor=COLORS[engine], alpha=.25)
            ax.scatter([pos + rng.uniform(-.12, .12) for _ in values], values,
                       color=COLORS[engine], alpha=.7, s=15, zorder=3)
        ax.set_xticks(range(1, len(present) + 1), [LABELS[e] for e in present])
        ax.set_yscale("log")
        ax.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value:g}"))
        ax.set_title(f"Q{int(task)} · {title}")
        ax.grid(axis="y", alpha=.2, which="both")
    axes[0].set_ylabel("Клиентская задержка, мс · логарифмическая шкала")
    figure.suptitle(f"Прогретый стенд · {metadata['repetitions']} измерения на вариант\n"
                   "Точки — все измерения; коробка — медиана и межквартильный диапазон", fontsize=12)
    finish(figure, output, "latency")

    figure, ax = plt.subplots(figsize=(9, 4.8), layout="constrained")
    speedups = stats["speedups"]
    for pos, row in enumerate(speedups):
        engine = row["variant"][3:]
        ax.hlines(pos, row["ci_low"], row["ci_high"], color=COLORS[engine], linewidth=3)
        ax.scatter(row["speedup"], pos, color=COLORS[engine], s=45, zorder=3)
        ax.annotate(f"{row['speedup']:.2f}×", (row["ci_high"], pos), xytext=(7, 0),
                    textcoords="offset points", va="center")
    ax.set_yticks(range(len(speedups)), [f"Q{int(r['task'])} · " + LABELS[r["variant"][3:]].replace("\n", " ") for r in speedups])
    ax.invert_yaxis()
    ax.set_xscale("log")
    ax.axvline(1, color="#475569", linestyle="--", linewidth=1)
    ax.grid(axis="x", alpha=.2, which="both")
    ax.set_xlabel("Медиана PostgreSQL / медиана ClickHouse · логарифмическая шкала")
    ax.set_title("Ускорение относительно PostgreSQL\n95% парный bootstrap-интервал по раундам")
    finish(figure, output, "speedup")

    figure, axes = plt.subplots(1, 3, figsize=(13, 4.6), layout="constrained")
    warmup = metadata["warmup"]
    for ax, (task, title) in zip(axes, TASKS.items()):
        for engine in ENGINES:
            series = [r for r in rows if r["variant"] == task + "_" + engine]
            if not series:
                continue
            x = [int(r["round"]) + (warmup if r["phase"] == "measure" else 0) for r in series]
            ax.plot(x, [float(r["client_ms"]) for r in series], ".-", color=COLORS[engine],
                    markersize=3.5, linewidth=1, label=LABELS[engine].replace("\n", " "))
        ax.axvspan(.5, warmup + .5, color="#cbd5e1", alpha=.45, label="Прогрев")
        ax.set_yscale("log")
        ax.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value:g}"))
        ax.set_title(f"Q{int(task)} · {title}")
        ax.set_xlabel("Номер раунда")
        ax.grid(axis="y", alpha=.2, which="both")
    axes[0].set_ylabel("Клиентская задержка, мс")
    axes[0].legend(fontsize=8)
    figure.suptitle("Прогрев сохранён в исходных данных и исключён из статистики", fontsize=12)
    finish(figure, output, "rounds")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    plot(parser.parse_args().directory)
