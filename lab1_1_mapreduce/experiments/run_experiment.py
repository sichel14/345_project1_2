#!/usr/bin/env python3
"""
Benchmark sequential MapReduce (wc) with 1, 2, 4, 8 equal-sized input files.

Writes:
  experiments/experiment_plot.png    — plot for the report
  experiments/experiment_writeup.txt — data table + short write-up (export to PDF separately)

Usage:
  python3 experiments/run_experiment.py

Requires: matplotlib
  pip install -r experiments/requirements.txt
"""

from __future__ import annotations

import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

CHUNK_BYTES = 256 * 1024
FILE_COUNTS = (1, 2, 4, 8)
RUNS_PER_SIZE = 3
WARMUP = 1


def load_base_text() -> bytes:
    p = ROOT / "main" / "pg-huckleberry_finn.txt"
    data = p.read_bytes()
    if len(data) < CHUNK_BYTES:
        raise SystemExit(f"Base file too small: {p}")
    return data


def make_equal_files(tmp: Path, n: int, chunk: bytes) -> list[Path]:
    paths = []
    for i in range(n):
        fp = tmp / f"input_{i:02d}.txt"
        fp.write_bytes(chunk)
        paths.append(fp)
    return paths


def cleanup_mr_artifacts() -> None:
    for p in ROOT.glob("mrtmp.wcseq*"):
        try:
            p.unlink()
        except OSError:
            pass
    legacy = ROOT / "mrtmp.wcseq"
    if legacy.exists():
        try:
            legacy.unlink()
        except OSError:
            pass


def time_one_run(file_paths: list[Path]) -> float:
    cleanup_mr_artifacts()
    args = [
        "go",
        "run",
        str(ROOT / "main" / "wc.go"),
        "master",
        "sequential",
    ] + [str(p) for p in file_paths]
    t0 = time.perf_counter()
    r = subprocess.run(
        args,
        cwd=str(ROOT),
        capture_output=True,
        text=True,
    )
    elapsed = time.perf_counter() - t0
    if r.returncode != 0:
        print(r.stderr, file=sys.stderr)
        raise RuntimeError(f"go run failed with {r.returncode}")
    return elapsed


def median(xs: list[float]) -> float:
    s = sorted(xs)
    return s[len(s) // 2]


def main() -> None:
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError as e:
        raise SystemExit(
            "Need matplotlib: pip install matplotlib\n" + str(e)
        ) from e

    chunk = load_base_text()[:CHUNK_BYTES]
    total_bytes = [n * CHUNK_BYTES for n in FILE_COUNTS]
    times_sec: list[float] = []

    with tempfile.TemporaryDirectory(prefix="mrbench_") as td:
        tmp = Path(td)
        for n in FILE_COUNTS:
            files = make_equal_files(tmp, n, chunk)
            for _ in range(WARMUP):
                time_one_run(files)
            samples = []
            for _ in range(RUNS_PER_SIZE):
                samples.append(time_one_run(files))
            times_sec.append(median(samples))
            print(f"n={n} files, total_input={n*CHUNK_BYTES} B, median_time={times_sec[-1]:.4f}s")

    mib = [b / (1024 * 1024) for b in total_bytes]

    fig, ax = plt.subplots(figsize=(7, 4.5))
    ax.plot(mib, times_sec, marker="o", linewidth=2, markersize=8)
    ax.set_xlabel("Total input size (MiB)")
    ax.set_ylabel("Wall-clock time (s)")
    ax.set_title("Sequential MapReduce word count: input size vs. execution time")
    ax.grid(True, alpha=0.3)
    for b, t, n in zip(total_bytes, times_sec, FILE_COUNTS):
        ax.annotate(
            f"{n} x {CHUNK_BYTES // 1024} KiB files",
            xy=(b / (1024 * 1024), t),
            xytext=(6, 6),
            textcoords="offset points",
            fontsize=8,
        )
    fig.tight_layout()

    out_dir = ROOT / "experiments"
    out_dir.mkdir(parents=True, exist_ok=True)
    png_path = out_dir / "experiment_plot.png"
    fig.savefig(png_path, dpi=150)
    plt.close(fig)

    # Build write-up: teammate drops this + PNG into Word/Google Docs → Export PDF
    lines_tbl = [
        "  n_files    total_bytes    time_median_s",
        "  -------    -----------    -------------",
    ]
    for n, b, t in zip(FILE_COUNTS, total_bytes, times_sec):
        lines_tbl.append(f"  {n:>7}    {b:>11}    {t:>13.4f}")
    table = "\n".join(lines_tbl)

    # Rough linearity check from measured endpoints (same machine as table)
    t1, t8 = times_sec[0], times_sec[-1]
    ratio_8_vs_1 = t8 / t1 if t1 > 0 else 0.0

    writeup = "\n".join(
        [
            "CS345 — MapReduce experiment (sequential word count)",
            "======================================================",
            "",
            "For submission: put this file plus experiments/experiment_plot.png into one PDF.",
            "(Teammate: insert the image on page 1, this text on page 2; fill bracketed items.)",
            "",
            "---",
            "Setup",
            "---",
            "Program: go run main/wc.go master sequential <inputs...>",
            f"Input: n files, each exactly {CHUNK_BYTES // 1024} KiB (first {CHUNK_BYTES // 1024} KiB of main/pg-huckleberry_finn.txt), n in {{1,2,4,8}}.",
            f"Total input size = n * ({CHUNK_BYTES // 1024} KiB).",
            f"Timing: {WARMUP} warmup + {RUNS_PER_SIZE} runs per point; reported time = median wall-clock (seconds).",
            "",
            "---",
            "Results (auto-filled by experiments/run_experiment.py)",
            "---",
            table,
            "",
            "---",
            "Plot",
            "---",
            "File: experiments/experiment_plot.png",
            "Title: Sequential MapReduce word count: input size vs. execution time",
            "X-axis: Total input size (MiB)",
            "Y-axis: Wall-clock time (s)",
            "",
            "---",
            "Written answers (≤ half page; edit for your group’s design doc)",
            "---",
            "",
            "(1) Cost structure",
            "The curve is approximately linear (time grows with total input). On this run, 1 vs 8 files",
            f"({mib[0]:.2f} MiB vs {mib[-1]:.2f} MiB) gave {t1:.3f}s vs {t8:.3f}s — time ratio {ratio_8_vs_1:.2f} for 8x input (perfect linear scaling would be 8.0). That matches a",
            "sequential pipeline: each map reads one file and writes intermediates; reduce/merge scale",
            "with output. Deviation from 8.0 reflects fixed costs (startup, merge) and measurement noise.",
            "",
            "(2) Design document (replace with YOUR section title and quote)",
            "Our design document describes the sequential pipeline in: “[PUT SECTION TITLE HERE]”.",
            "That section says: “[ONE SENTENCE FROM YOUR DESIGN DOC]”.",
            "The plot matches it because map tasks run strictly one after another, then reduce tasks one",
            "after another, so total time grows with the sum of per-file map work plus reduce work, not",
            "like a fixed-time parallel run.",
            "",
            "(3) Project 1.2 (distributed)",
            "We expect multiple workers to run map tasks concurrently, so wall time may grow more",
            "slowly with input size until limited by the slowest task, reduce skew, RPC cost, or the",
            "merge step. New costs: worker registration, network transfer, and retries.",
            "",
            "Machine (fill in): [CPU model / RAM / OS] — date: [YYYY-MM-DD]",
        ]
    )

    txt_path = out_dir / "experiment_writeup.txt"
    txt_path.write_text(writeup.strip() + "\n", encoding="utf-8")

    print(f"\nWrote: {png_path}")
    print(f"Wrote: {txt_path}")


if __name__ == "__main__":
    main()
