# SPDX-FileCopyrightText: 2026 Arcangelo Massari <arcangelo.massari@unibo.it>
#
# SPDX-License-Identifier: ISC

import argparse
from pathlib import Path

import matplotlib as mpl

mpl.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
from analyze_results import (
    DATA_DIR,
    _format_log_axis,
    _save_plot,
    load_measured_ostrich_results,
    load_ostrich_dm_by_version,
    load_ostrich_vm_by_version,
    load_ostrich_vq_median,
    load_r43ples_dm_by_version,
    load_r43ples_vm_by_version,
    load_r43ples_vq_median,
    load_results,
    load_tal_dm_by_version,
    load_tal_vm_by_version,
    load_tal_vq_median,
    validate_manifest,
    validate_result_counts,
)
from matplotlib.artist import Artist
from matplotlib.axes import Axes
from matplotlib.legend import Legend
from matplotlib.legend_handler import HandlerPatch
from matplotlib.lines import Line2D
from matplotlib.patches import Circle, Patch
from matplotlib.transforms import Transform
from rich.console import Console

console = Console()

CORPORA = {
    "bear-a": {
        "label": "BEAR-A (58 ver.)",
        "linestyle": (0, (1, 2)),
        "alpha": 1,
        "zorder": 2,
        "hatch": "..",
        "query_sets": (
            "s-low",
            "s-high",
            "p-low",
            "p-high",
            "o-low",
            "o-high",
            "sp-low",
            "sp-high",
            "po-low",
            "po-high",
            "so-low",
            "spo",
        ),
    },
    "bear-b-daily": {
        "label": "daily (89 ver.)",
        "linestyle": "-",
        "alpha": 1,
        "zorder": 2,
        "hatch": "",
        "query_sets": ("p", "po"),
    },
    "bear-b-hourly": {
        "label": "hourly (1,299 ver.)",
        "linestyle": (0, (8, 4)),
        "alpha": 1,
        "zorder": 2,
        "hatch": "//",
        "query_sets": ("p", "po"),
    },
    "bear-b-instant": {
        "label": "instant (21,046 ver.)",
        "linestyle": "-",
        "alpha": 0.4,
        "zorder": 1,
        "hatch": "xx",
        "query_sets": ("p", "po"),
    },
}
SYSTEMS = {
    "Time-Agnostic Library": "#0072B2",
    "OSTRICH": "#D55E00",
    "R43ples": "#009E73",
}
LEGEND_POSITIONS = {
    "Time-Agnostic Library": ("upper left", 42),
    "OSTRICH": ("lower left", 0.26),
    "R43ples": ("upper left", 9_000),
}


class CentredHatchHandler(HandlerPatch):
    """Centre the dots and the diagonal lines of a hatch in its legend box.

    Matplotlib aligns a hatch with the whole figure, so a box as small as a
    legend key shows an arbitrary crop of it.
    """

    MARKS = 3
    DOT_RADIUS = 0.6

    def create_artists(
        self,
        legend: Legend,
        orig_handle: Artist,
        xdescent: float,
        ydescent: float,
        width: float,
        height: float,
        fontsize: float,
        trans: Transform,
    ) -> list[Artist]:
        (box,) = super().create_artists(
            legend, orig_handle, xdescent, ydescent, width, height, fontsize, trans
        )
        hatch = orig_handle.properties()["hatch"]
        if hatch not in ("..", "//"):
            return [box]
        box.set(hatch=None)
        middle = height / 2
        marks: list[Artist] = []
        for index in range(self.MARKS):
            x = (index + 0.5) * width / self.MARKS - xdescent
            y = middle - ydescent
            if hatch == "..":
                marks.append(
                    Circle((x, y), self.DOT_RADIUS, color="black", transform=trans)
                )
            else:
                marks.append(
                    Line2D(
                        [x - middle, x + middle],
                        [y - middle, y + middle],
                        color="black",
                        linewidth=plt.rcParams["hatch.linewidth"],
                        solid_capstyle="butt",
                        transform=trans,
                    )
                )
        return [box, *marks]


class Corpus:
    def __init__(self, name: str) -> None:
        self.name = name
        self.style = CORPORA[name]
        self.tal = load_results(DATA_DIR / f"benchmark_results_{name}.json")
        ostrich_results = DATA_DIR / f"ostrich_benchmark_results_{name}.json"
        self.ostrich_raw = [
            DATA_DIR / f"ostrich_raw_{query_set}_{name}.txt"
            for query_set in self.style["query_sets"]
        ]
        r43ples_results = DATA_DIR / f"r43ples_benchmark_results_{name}.json"
        self.r43ples = r43ples_results if r43ples_results.exists() else None
        # The OSTRICH evaluator never queries the last ingested version, so the
        # delta grid shared by all systems stops before it.
        self.last_version = max(
            entry["version_index"] for entry in self.tal["results"]["vm"]
        )
        self.comparison_files = [ostrich_results, r43ples_results]
        load_measured_ostrich_results(ostrich_results)

    def validate(self, *, strict: bool) -> None:
        validate_manifest(self.tal, self.comparison_files, strict=strict)
        validate_result_counts(self.tal, self.comparison_files, strict=strict)


def _normalize_keys(data: dict[int, float]) -> tuple[list[float], list[float]]:
    versions = sorted(data.keys())
    max_v = max(versions)
    pct = [v / max_v * 100 for v in versions]
    vals = [data[v] for v in versions]
    return pct, vals


def _format_ms_label(ms: float) -> str:
    if ms >= 60_000:
        return f"{ms / 60_000:.1f} min"
    if ms >= 1_000:
        return f"{ms / 1_000:.1f} s"
    if ms < 0.1:
        return f"{ms:.3f} ms"
    if ms < 1:
        return f"{ms:.2f} ms"
    return f"{ms:.1f} ms"


def _format_range(vals: list[float]) -> str:
    low = _format_ms_label(min(vals))
    high = _format_ms_label(max(vals))
    low_value, low_unit = low.split()
    return f"{low_value if high.endswith(f' {low_unit}') else low} to {high}"


def _plot_line(
    ax: Axes,
    data: dict[int, float],
    system: str,
    corpus: Corpus,
) -> None:
    pct, vals = _normalize_keys(data)
    ax.plot(
        pct,
        vals,
        color=SYSTEMS[system],
        linestyle=corpus.style["linestyle"],
        alpha=corpus.style["alpha"],
        zorder=corpus.style["zorder"],
        linewidth=1.5,
        label=f"{corpus.style['label']}: {_format_range(vals)}",
    )


def _plot_lines(ax: Axes, corpora: list[Corpus], query_type: str) -> None:
    for corpus in corpora:
        if query_type == "vm":
            tal = load_tal_vm_by_version(corpus.tal["results"]["vm"])
            ostrich = load_ostrich_vm_by_version(corpus.ostrich_raw)
            r43ples = (
                load_r43ples_vm_by_version(corpus.r43ples) if corpus.r43ples else {}
            )
        else:
            tal = load_tal_dm_by_version(corpus.tal["results"]["sd"])
            ostrich = load_ostrich_dm_by_version(corpus.ostrich_raw)
            r43ples = (
                load_r43ples_dm_by_version(corpus.r43ples) if corpus.r43ples else {}
            )
            tal.pop(corpus.last_version, None)
            r43ples.pop(corpus.last_version, None)
        _plot_line(ax, tal, "Time-Agnostic Library", corpus)
        _plot_line(ax, ostrich, "OSTRICH", corpus)
        if r43ples:
            _plot_line(ax, r43ples, "R43ples", corpus)


def _add_system_legends(ax: Axes) -> None:
    for system, color in SYSTEMS.items():
        loc, lookup_time = LEGEND_POSITIONS[system]
        legend = ax.legend(
            handles=[line for line in ax.lines if line.get_color() == color],
            title=system,
            title_fontproperties={"size": 8, "weight": "bold"},
            alignment="left",
            fontsize=7.5,
            handlelength=3,
            ncol=2,
            loc=loc,
            bbox_to_anchor=(0.01, lookup_time),
            bbox_transform=ax.get_yaxis_transform(),
            borderaxespad=0,
        )
        ax.add_artist(legend)


def plot_vm_combined(corpora: list[Corpus], plot_dir: Path) -> None:
    fig, ax = plt.subplots(figsize=(8, 5))
    _plot_lines(ax, corpora, "vm")
    _format_log_axis(ax)
    ax.set_xlabel("Version (% of total)")
    ax.set_ylabel("Lookup time (ms)")
    ax.set_title("SV: median across all triple patterns")
    _add_system_legends(ax)
    ax.grid(visible=True, alpha=0.3)
    fig.tight_layout()
    _save_plot(fig, plot_dir, "vm_comparison")


def plot_dm_combined(corpora: list[Corpus], plot_dir: Path) -> None:
    fig, ax = plt.subplots(figsize=(8, 5))
    _plot_lines(ax, corpora, "dm")
    _format_log_axis(ax)
    ax.set_xlabel("Delta target version (% of total)")
    ax.set_ylabel("Lookup time (ms)")
    ax.set_title("SD: median across all triple patterns from V0")
    _add_system_legends(ax)
    ax.grid(visible=True, alpha=0.3)
    fig.tight_layout()
    _save_plot(fig, plot_dir, "dm_comparison")


def plot_vq_combined(corpora: list[Corpus], plot_dir: Path) -> None:
    fig, ax = plt.subplots(figsize=(9, 5))
    groups = list(SYSTEMS)
    x = np.arange(len(groups))
    width = 0.9 / len(corpora)
    for index, corpus in enumerate(corpora):
        values = [
            load_tal_vq_median(corpus.tal["results"]["cv"]),
            load_ostrich_vq_median(corpus.ostrich_raw),
            load_r43ples_vq_median(corpus.r43ples) if corpus.r43ples else None,
        ]
        offsets = x + (index - (len(corpora) - 1) / 2) * width
        bars = ax.bar(
            offsets,
            [value or 0 for value in values],
            width,
            color=list(SYSTEMS.values()),
            edgecolor="black",
            hatch=corpus.style["hatch"],
        )
        for bar, value in zip(bars, values, strict=True):
            if value:
                ax.text(
                    bar.get_x() + bar.get_width() / 2,
                    value,
                    _format_ms_label(value),
                    ha="center",
                    va="bottom",
                    fontsize=8,
                )
    ax.legend(
        handles=[
            Patch(
                facecolor="white",
                edgecolor="black",
                hatch=corpus.style["hatch"],
                label=corpus.style["label"],
            )
            for corpus in corpora
        ],
        handler_map={Patch: CentredHatchHandler()},
        fontsize=9,
    )
    ax.set_xticks(x)
    ax.set_xticklabels(groups)
    _format_log_axis(ax)
    ax.set_ylabel("Lookup time (ms)")
    ax.set_title("CV: median across all triple patterns")
    ax.grid(visible=True, alpha=0.3, axis="y")
    fig.tight_layout()
    _save_plot(fig, plot_dir, "vq_comparison")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--lenient",
        action="store_true",
        help="Report revision and result-count differences between the systems "
        "instead of failing",
    )
    args = parser.parse_args()
    plot_dir = DATA_DIR / "analysis" / "combined" / "plots"
    console.rule("[bold]Loading data")
    corpora = [Corpus(name) for name in CORPORA]
    for corpus in corpora:
        corpus.validate(strict=not args.lenient)
    console.rule("[bold]Generating combined plots")
    plot_vm_combined(corpora, plot_dir)
    plot_dm_combined(corpora, plot_dir)
    plot_vq_combined(corpora, plot_dir)
    console.print("[bold green]Done.[/bold green]")


if __name__ == "__main__":
    main()
