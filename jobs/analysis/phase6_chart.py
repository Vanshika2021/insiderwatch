"""Phase 6 chart: test-set precision among the top k% of trades by each score (trade level and clustered).

  python3 jobs/analysis/phase6_chart.py ~/iw_phase6 runs/phase6_chart.png   # needs matplotlib
Reads curve.csv / curve_clustered.csv and metrics.json written by phase6_model.py / phase6_check.py.
"""
import csv
import json
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

SERIES = [  # score, label, color (categorical slots 1-5), line style
    ("p_gbt", "GBT (trade-time)", "#257de0", "-"),
    ("p_lr", "Logistic (trade-time)", "#f47230", "-"),
    ("ml_score_f", "ml_score (uses 8-K)", "#00b894", "--"),
    ("rule_score_v1", "rule_score (uses 8-K)", "#f2a600", "--"),
    ("rule_tradetime", "rule_score, trade-time parts", "#ee7fac", ":"),
]
TEXT, MUTED, GRID = "#191919", "#666666", "#e6e6e6"


def read(path):
    out = {}
    with open(path) as fh:
        for r in csv.DictReader(fh):
            out.setdefault(r["score"], []).append((float(r["top_frac"]) * 100, float(r["precision"]) * 100))
    return {k: sorted(v) for k, v in out.items()}


def panel(ax, curves, base, title):
    for s, label, color, ls in SERIES:
        if s not in curves:
            continue
        x, y = zip(*curves[s])
        ax.plot(x, y, color=color, lw=2, ls=ls, marker="o", ms=4, label=label)
    ax.axhline(base * 100, color=MUTED, lw=1, ls=(0, (4, 3)), label="base rate (all test trades)")
    ax.set_title(f"{title}: base rate {base:.1%}", loc="left", fontsize=10, color=TEXT)
    ax.set_xscale("log")
    ax.set_xticks([0.2, 0.5, 1, 2, 5, 10, 20, 50])
    ax.set_xticklabels(["0.2", "0.5", "1", "2", "5", "10", "20", "50"])
    ax.set_xlabel("Top k% of test trades by score", color=TEXT, fontsize=9)
    ax.set_ylim(0, 102)
    ax.grid(True, color=GRID, lw=0.8)
    ax.tick_params(colors=MUTED, labelsize=8)
    for sp in ("top", "right"):
        ax.spines[sp].set_visible(False)
    for sp in ("left", "bottom"):
        ax.spines[sp].set_color(GRID)


def main():
    d, out = sys.argv[1], sys.argv[2]
    m = json.load(open(os.path.join(d, "metrics.json")))
    c = json.load(open(os.path.join(d, "check.json")))
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.6), sharey=True)
    panel(axes[0], read(os.path.join(d, "curve.csv")), m["results"]["test"]["base_rate"],
          "Per trade (lot)")
    panel(axes[1], read(os.path.join(d, "curve_clustered.csv")), c["clustered"]["base_rate"],
          "Per cluster (issuer, day, buy/sell)")
    axes[0].set_ylabel("Precision: share followed by a\nmaterial 8-K on the right side (%)", color=TEXT, fontsize=9)
    h, lab = axes[0].get_legend_handles_labels()
    fig.legend(h, lab, loc="lower center", ncol=6, frameon=False, fontsize=8, bbox_to_anchor=(0.5, 0.035))
    fig.suptitle("Phase 6, test set 2023-2025: how often the top-ranked trades are followed by a material 8-K "
                 "in their direction", x=0.01, ha="left", fontsize=11, color=TEXT)
    fig.text(0.01, 0.005, "Dashed lines use the linked 8-K itself, so they are not trade-time predictors.",
             fontsize=7.5, color=MUTED)
    fig.tight_layout(rect=(0, 0.1, 1, 0.95))
    fig.savefig(out, dpi=150)
    print(f"wrote {out}")


if __name__ == "__main__":
    main()
