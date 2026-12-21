"""Generate the vector figures of the report from the archived run artifacts.

    python scripts/generate_report_figures.py [--run docs/runs/run1-bad5a0] [--out docs/figures]

Every plotted value is read from the run directory (metrics.json, idempotence.json, CSV files).
The only constants are presentation choices and two design parameters documented in DESIGN_DOC.md:
the 5 s trigger interval and the 15 s latency objective. Output PDFs are deterministic (no creation date).
"""
from __future__ import annotations

import argparse
import csv
import json
import statistics
from collections import Counter
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
TRIGGER_MS = 5_000            # TRIGGER_INTERVAL of the run (DESIGN_DOC.md §8, notebook cell 10)
LATENCY_TARGET_MS = 15_000    # latency objective (DESIGN_DOC.md §1)

# Okabe-Ito colour-blind-safe palette.
C = {"blue": "#0072B2", "orange": "#E69F00", "green": "#009E73", "red": "#D55E00",
     "purple": "#CC79A7", "sky": "#56B4E9", "grey": "#6E6E6E", "light": "#BBBBBB"}
QUERY_COLOR = {"positions_dlq": C["blue"], "metrics_alerts": C["orange"]}
SEVERITY_COLOR = {"CRITICAL": C["red"], "HIGH": C["orange"]}
WIDTH = 6.3  # inches, about \linewidth with 2.5 cm margins on A4

plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 9, "axes.titlesize": 10, "axes.labelsize": 9,
    "xtick.labelsize": 8, "ytick.labelsize": 8, "legend.fontsize": 8, "legend.frameon": False,
    "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True, "grid.color": "#E5E5E5",
    "grid.linewidth": 0.6, "axes.axisbelow": True, "pdf.fonttype": 42, "savefig.bbox": "tight",
    "savefig.pad_inches": 0.03,
})


def read_csv(path: Path) -> list[dict]:
    with open(path, encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def save(fig, out: Path, name: str) -> Path:
    path = out / name
    fig.savefig(path, format="pdf", bbox_inches="tight", metadata={"CreationDate": None, "ModDate": None})
    plt.close(fig)
    return path


def fmt_int(v: float) -> str:
    return f"{v:,.0f}"


def fmt_num(v: float) -> str:
    """7647.5 -> '7,647.5' ; 8321.0 -> '8,321'."""
    return fmt_int(v) if float(v).is_integer() else f"{v:,.1f}"


# --------------------------------------------------------------------------- figures
def fig_dlq(run: Path, out: Path) -> Path:
    rows = sorted(((r["error_reason"], int(r["n"])) for r in read_csv(run / "dlq_by_reason.csv")),
                  key=lambda x: (x[1], x[0]))
    total = sum(n for _, n in rows)
    fig, ax = plt.subplots(figsize=(WIDTH, 2.6))
    bars = ax.barh([r for r, _ in rows], [n for _, n in rows], color=C["blue"], height=0.6)
    ax.bar_label(bars, padding=3, fontsize=8)
    ax.set_xlabel("messages routed to the DLQ")
    ax.set_title(f"DLQ by error reason ({len(rows)} reasons, total = {total})", loc="left")
    ax.grid(axis="y", visible=False)
    ax.set_xlim(0, max(n for _, n in rows) * 1.2)
    ax.xaxis.get_major_locator().set_params(integer=True)
    return save(fig, out, "dlq_by_reason.pdf")


def fig_alerts(run: Path, out: Path) -> Path:
    alerts = read_csv(run / "alerts.csv")
    audit = read_csv(run / "batch_audit.csv")
    emissions = sum(int(r["n_alerts"]) for r in audit)
    counts = Counter((a["alert_type"], a["severity"]) for a in alerts)
    order = ["SQUAWK_7700", "SQUAWK_7600", "SQUAWK_7500", "ALTITUDE_EXCURSION"]
    types = [t for t in order if any(k[0] == t for k in counts)] + sorted({k[0] for k in counts} - set(order))
    fig, (ax, ax2) = plt.subplots(1, 2, figsize=(WIDTH, 2.6), gridspec_kw={"width_ratios": [3, 1.25]})
    for i, t in enumerate(types):
        sev = next(s for (tt, s) in counts if tt == t)
        b = ax.bar(i, counts[(t, sev)], color=SEVERITY_COLOR.get(sev, C["grey"]), width=0.6)
        ax.bar_label(b, padding=2, fontsize=8)
    ax.set_xticks(range(len(types)), [t.replace("_", "\n", 1) if t.startswith("ALT") else t for t in types])
    ax.set_ylabel("consolidated alerts")
    ax.set_ylim(0, max(counts.values()) * 1.25)
    ax.yaxis.get_major_locator().set_params(integer=True)
    ax.grid(axis="x", visible=False)
    ax.set_title(f"Consolidated alerts by type (total = {len(alerts)})", loc="left")
    handles = [plt.Rectangle((0, 0), 1, 1, color=SEVERITY_COLOR[s]) for s in ("CRITICAL", "HIGH")]
    ax.legend(handles, ["CRITICAL", "HIGH"], loc="upper right", title="severity", title_fontsize=8)

    b = ax2.bar([0, 1], [emissions, len(alerts)], color=[C["light"], C["blue"]], width=0.6)
    ax2.bar_label(b, padding=2, fontsize=8)
    ax2.set_xticks([0, 1], ["emissions\n(batch_audit)", "consolidated\n(alerts)"])
    ax2.set_ylim(0, emissions * 1.2)
    ax2.grid(axis="x", visible=False)
    ax2.set_title("Upsert on alert_id", loc="left")
    fig.tight_layout(w_pad=2.5)
    return save(fig, out, "alerts_summary.pdf")


def fig_batches(run: Path, out: Path) -> Path:
    audit = read_csv(run / "batch_audit.csv")
    progress = read_csv(run / "query_progress.csv")
    queries = ["positions_dlq", "metrics_alerts"]
    fig, axes = plt.subplots(3, 1, figsize=(WIDTH, 6.6), sharex=True)
    panels = [(axes[0], audit, "duration_ms", "duration_ms", "foreachBatch duration per micro-batch (batch_audit.csv)"),
              (axes[1], progress, "trigger_ms", "trigger_ms", "Trigger execution time per micro-batch (query_progress.csv)")]
    for ax, rows, col, label, title in panels:
        for q in queries:
            pts = sorted((int(r["batch_id"]), float(r[col])) for r in rows if r["query_name"] == q and r[col])
            med = statistics.median(v for _, v in pts)
            ax.plot([x for x, _ in pts], [v for _, v in pts], marker="o", ms=3, lw=1.2, color=QUERY_COLOR[q],
                    label=f"{q}: n = {len(pts)}, median = {fmt_num(med)} ms")
            ax.axhline(med, color=QUERY_COLOR[q], lw=0.9, ls=":")
        ax.axhline(TRIGGER_MS, color=C["red"], lw=1.0, ls="--", label=f"trigger interval ({TRIGGER_MS:,} ms)")
        ax.set_ylabel(f"{label} (ms)")
        ax.set_title(title, loc="left")
        ax.legend(loc="upper right", fontsize=7)
    ax = axes[2]
    for q in queries:
        pts = sorted((int(r["batch_id"]), int(r["num_input_rows"] or 0)) for r in progress if r["query_name"] == q)
        ax.plot([x for x, _ in pts], [v for _, v in pts], marker="o", ms=3, lw=1.2, color=QUERY_COLOR[q], label=q)
    ax.set_ylabel("input rows per batch")
    ax.set_xlabel("batch_id")
    ax.set_title("Input rows per micro-batch (query_progress.csv)", loc="left")
    ax.legend(loc="upper right", fontsize=7)
    ax.xaxis.get_major_locator().set_params(integer=True)
    fig.tight_layout(h_pad=1.2)
    return save(fig, out, "batch_duration_and_throughput.pdf")


def fig_latency(run: Path, out: Path) -> Path:
    p50, p95, p99 = json.loads((run / "metrics.json").read_text("utf-8"))["ingest_to_db_ms_p50_p95_p99"]
    labels, vals = ["p50", "p95", "p99"], [p50, p95, p99]
    fig, ax = plt.subplots(figsize=(WIDTH, 1.9))
    colors = [C["blue"] if v <= LATENCY_TARGET_MS else C["red"] for v in vals]
    bars = ax.barh(labels, vals, color=colors, height=0.55)
    ax.bar_label(bars, labels=[f"{v:,.1f} ms" for v in vals], padding=3, fontsize=8)
    ax.axvline(LATENCY_TARGET_MS, color=C["grey"], ls="--", lw=1.0)
    ax.annotate(f"{LATENCY_TARGET_MS:,} ms target", xy=(LATENCY_TARGET_MS, 1.0), xycoords=("data", "axes fraction"),
                xytext=(3, -2), textcoords="offset points", va="top", fontsize=7, color=C["grey"])
    ax.invert_yaxis()
    ax.set_xlim(0, max(vals) * 1.22)
    ax.set_xlabel("ingest → database latency of on-time positions (ms)")
    ax.grid(axis="y", visible=False)
    ax.set_title("Latency percentiles (metrics.json)", loc="left")
    return save(fig, out, "latency_percentiles.pdf")


def fig_idempotence(run: Path, out: Path) -> Path:
    d = json.loads((run / "idempotence.json").read_text("utf-8"))
    keys = d["stable_keys"]
    topics = list(d["kafka_before"])
    fig, (ax, ax2) = plt.subplots(1, 2, figsize=(WIDTH, 3.2), gridspec_kw={"width_ratios": [2.3, 1]})
    w = 0.38
    for ax_, names, before, after in ((ax, keys, d["before"], d["after"]),
                                      (ax2, topics, d["kafka_before"], d["kafka_after"])):
        xs = range(len(names))
        ax_.bar([x - w / 2 for x in xs], [before[k] for k in names], w, color=C["light"], label="before replay")
        ax_.bar([x + w / 2 for x in xs], [after[k] for k in names], w, color=C["blue"], label="after replay")
        ax_.set_yscale("log")
        top = max(max(before[k], after[k]) for k in names)
        ax_.set_ylim(0.5, top * (6 if ax_ is ax else 40))  # place pour les annotations sur 2 lignes
        ax_.grid(axis="x", visible=False)
        ax_.set_xticks(list(xs), names, rotation=35, ha="right", rotation_mode="anchor")
        for x, k in zip(xs, names):
            delta = after[k] - before[k]
            text = (f"{fmt_int(before[k])}→{fmt_int(after[k])}\n" if ax_ is ax2 else "") + \
                   (f"Δ = {delta:+d}" if delta else "Δ = 0")
            ax_.annotate(text, xy=(x, max(before[k], after[k])), xytext=(0, 3), textcoords="offset points",
                         ha="center", va="bottom", fontsize=7 if ax_ is ax else 6.5,
                         color=C["green"] if delta == 0 else C["red"])
    ax.set_ylabel("count (log scale)")
    ax.set_title(f"PostgreSQL stable keys (idempotent: {str(d['idempotent']).lower()})", loc="left")
    ax2.set_title("Kafka topics (messages)", loc="left")
    handles, labels = ax.get_legend_handles_labels()
    fig.legend(handles, labels, loc="lower center", ncols=2, bbox_to_anchor=(0.5, -0.02))
    fig.tight_layout(w_pad=2.0, rect=(0, 0.06, 1, 1))
    return save(fig, out, "idempotence_comparison.pdf")


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--run", default=str(ROOT / "docs" / "runs" / "run1-bad5a0"))
    p.add_argument("--out", default=str(ROOT / "docs" / "figures"))
    a = p.parse_args(argv)
    run, out = Path(a.run), Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    for f in (fig_dlq, fig_alerts, fig_batches, fig_latency, fig_idempotence):
        path = f(run, out)
        print(f"{path.relative_to(ROOT) if path.is_relative_to(ROOT) else path}  ({path.stat().st_size:,} bytes)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
