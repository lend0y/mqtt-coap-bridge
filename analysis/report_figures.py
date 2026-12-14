"""Grafik ringkas untuk laporan (R1 dan R2 berdampingan).

    python analysis/report_figures.py data
"""

from __future__ import annotations

import argparse
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib.colors import LinearSegmentedColormap  # noqa: E402

CMAP = LinearSegmentedColormap.from_list("b", ["#84b9f3", "#257de0", "#0e3d7e"])

plt.rcParams.update({
    "font.size": 8,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.titlesize": 8.5,
    "legend.fontsize": 7,
})

SCENARIOS = (("R1", "R1: MQTT ke CoAP"), ("R2", "R2: CoAP ke MQTT"))


def plot_runs(ax, minutes: pd.DataFrame, runs: pd.DataFrame, scenario: str,
              column: str, scale: float, title: str) -> None:
    data = minutes[minutes["run_id"].str.startswith(scenario)]
    for i, (run_id, group) in enumerate(data.groupby("run_id")):
        rate = int(runs.loc[runs["run_id"] == run_id, "rate"].iloc[0])
        ax.plot(group["minute"], group[column] * scale, "-o", ms=2.8, lw=1.2,
                color=CMAP(i / 9), label=f"{rate}/mnt")
    ax.set_title(title, loc="left")
    ax.set_xlabel("menit ke-")
    ax.set_xticks(range(1, 11))
    ax.grid(axis="y", color="#e8e8e8", lw=0.6)


def combo_plot(minutes: pd.DataFrame, runs: pd.DataFrame, column: str,
               ylabel: str, path: Path, scale: float = 1.0) -> None:
    fig, axes = plt.subplots(1, 2, figsize=(7.2, 2.9))
    for ax, (scenario, title) in zip(axes, SCENARIOS):
        plot_runs(ax, minutes, runs, scenario, column, scale, title)
        ax.set_ylabel(ylabel)
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="lower center", ncol=10, frameon=False,
               title="laju pengulangan (pesan/menit)", title_fontsize=7,
               columnspacing=1.0, handlelength=1.4)
    fig.tight_layout(rect=(0, 0.13, 1, 1))
    fig.savefig(path, dpi=220)
    plt.close(fig)


def success_plot(runs: pd.DataFrame, path: Path) -> None:
    r1 = runs[runs["scenario"] == "R1"]
    r2 = runs[runs["scenario"] == "R2"]
    blue, orange, grey = "#257de0", "#f47230", "#8a8a8a"
    fig, (left, right) = plt.subplots(1, 2, figsize=(7.2, 2.7))

    left.axvline(60, color=grey, lw=0.8, ls="--")
    left.text(61.5, 63, "laju polling\n1 pesan/detik", color="#555", fontsize=7)
    left.plot(r1["rate"], r1["success_pct"], "-o", color=blue, lw=1.6, ms=4,
              label="R1 MQTT ke CoAP")
    left.plot(r2["rate"], r2["success_pct"], "-o", color=orange, lw=1.6, ms=4,
              label="R2 CoAP ke MQTT")
    left.set_ylim(50, 104)
    left.set_xticks(range(10, 101, 10))
    left.set_xlabel("laju (pesan/menit)")
    left.set_ylabel("keberhasilan (%)")
    left.grid(axis="y", color="#e8e8e8", lw=0.6)
    left.legend(frameon=False, loc="lower left")
    left.set_title("(a) Keberhasilan konversi", loc="left")

    right.plot(r2["rate"], r2["n_sent"], "-o", color=grey, lw=1.6, ms=4,
               label="dikirim")
    right.plot(r2["rate"], r2["n_received"], "-o", color=orange, lw=1.6, ms=4,
               label="diterima subscriber")
    right.axhline(600, color="#555", lw=0.8, ls=":")
    right.text(10, 625, "~600 GET dalam 600 s", fontsize=7, color="#555")
    right.set_xticks(range(10, 101, 10))
    right.set_xlabel("laju (pesan/menit)")
    right.set_ylabel("pesan per run")
    right.grid(axis="y", color="#e8e8e8", lw=0.6)
    right.legend(frameon=False, loc="upper left", bbox_to_anchor=(0, 0.9))
    right.set_title("(b) R2: dikirim vs diterima", loc="left")

    fig.tight_layout()
    fig.savefig(path, dpi=220)
    plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("data", nargs="?", default="data",
                        help="folder data (berisi summary/)")
    args = parser.parse_args()

    base = Path(args.data)
    minutes = pd.read_csv(base / "summary" / "summary_minutes.csv")
    runs = pd.read_csv(base / "summary" / "summary_runs.csv")
    figures = base / "figures"
    figures.mkdir(parents=True, exist_ok=True)

    combo_plot(minutes, runs, "e2e_mean_s", "delay (ms)",
               figures / "report_e2e.png", scale=1000)
    combo_plot(minutes, runs, "conv_mean_s", "delay (ms)",
               figures / "report_conv.png", scale=1000)
    combo_plot(minutes, runs, "cpu_mean_pct", "CPU (%)",
               figures / "report_cpu.png")
    success_plot(runs, figures / "report_success.png")
    print(f"ditulis grafik laporan ke {figures}")


if __name__ == "__main__":
    main()
