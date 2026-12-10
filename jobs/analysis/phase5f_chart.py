"""Phase 5f chart: case timelines (Ontrak / Peizer 2021, Comtech 2023-2024) from phase5f_check.py exports.

  python3 jobs/analysis/phase5f_chart.py ~/iw_phase5f runs/phase5f_cases.png   # needs matplotlib
"""
import csv
import datetime as dt
import json
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402

BLUE, ORANGE, GRAY, TEXT, MUTED, GRID = "#257de0", "#f47230", "#a0a0a0", "#191919", "#666666", "#e6e6e6"
D = lambda s: dt.date.fromisoformat(s[:10])


def rows(path):
    with open(path) as fh:
        return list(csv.DictReader(fh))


def style(ax):
    ax.grid(True, axis="y", color=GRID, lw=0.8)
    ax.tick_params(colors=MUTED, labelsize=8)
    for sp in ("top", "right"):
        ax.spines[sp].set_visible(False)
    for sp in ("left", "bottom"):
        ax.spines[sp].set_color(GRID)


def main():
    d, out = sys.argv[1], sys.argv[2]
    chk = json.load(open(os.path.join(d, "check.json")))
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(12, 4.8))

    # Peizer: cumulative sales, plan adoption dates, 8-Ks (materiality unknown: no prices)
    t = sorted((D(r["trans_date"]), float(r["value"])) for r in rows(os.path.join(d, "timeline_peizer_trades.csv"))
               if r["owner_name"].upper().startswith("PEIZER") and r["trans_code"] == "S")
    xs, cum, s = [], [], 0.0
    for x, v in t:
        s += v
        xs.append(x)
        cum.append(s / 1e6)
    a1.step(xs, cum, where="post", color=BLUE, lw=2)
    a1.annotate(f"${cum[-1]:.1f}M in {len(t)} sale lots", (xs[-1], cum[-1]), xytext=(-6, 6), textcoords="offset points",
                ha="right", fontsize=8, color=TEXT)
    for day, lab in [("2021-05-10", "plan adopted 5/10"), ("2021-08-13", "new plan 8/13")]:
        a1.axvline(D(day), color=MUTED, lw=1, ls=(0, (2, 2)))
        a1.text(D(day), cum[-1] * 0.97, " " + lab, fontsize=7.5, color=MUTED, va="top")
    ev = [D(r["filing_date"]) for r in rows(os.path.join(d, "timeline_peizer_8k.csv"))
          if "2021-04-15" <= r["filing_date"] <= "2021-10-15"]
    a1.plot(ev, [0.6] * len(ev), "|", color=ORANGE, ms=12, mew=2)
    a1.text(D("2021-06-05"), 1.2, "8-K filings (no prices: materiality unknown)", fontsize=7.5, color=TEXT)
    c = [x for x in chk["cases"]["peizer"]["campaigns"] if x["trans_code"] == "S"][0]
    a1.text(0.55, 0.42, f"One campaign, {c['n_lots']} lots\ncampaign rule {c['camp_rule_score']:.1f} (needs 70)\n"
            f"campaign ML {c['camp_ml_score']:.1f} (needs 95)\nreview_young_plan: yes (plan age {c['min_plan_age']:.0f} d)",
            transform=a1.transAxes, fontsize=8, color=TEXT, va="top",
            bbox=dict(boxstyle="round,pad=0.4", fc="white", ec=GRID))
    a1.set_ylabel("Cumulative sales ($M)", fontsize=9, color=TEXT)
    a1.set_title("Ontrak / Peizer, 2021", loc="left", fontsize=10, color=TEXT)
    a1.set_xlim(D("2021-04-20"), D("2021-10-10"))
    a1.set_ylim(0, cum[-1] * 1.12)
    a1.xaxis.set_major_formatter(mdates.DateFormatter("%b"))
    style(a1)

    # Comtech: 8-K ar_5 and insider purchase dates
    ev = [(D(r["filing_date"]), float(r["ar_5"]) * 100, r["material"] == "True")
          for r in rows(os.path.join(d, "timeline_peterman_8k.csv")) if r["ar_5"]]
    for x, y, m in ev:
        a2.vlines(x, 0, y, color=BLUE if m else GRAY, lw=2.5)
    a2.axhline(0, color=MUTED, lw=0.8)
    tr = rows(os.path.join(d, "timeline_peterman_trades.csv"))
    pet = sorted({D(r["trans_date"]) for r in tr if r["owner_name"].startswith("Peterman")})
    oth = sorted({D(r["trans_date"]) for r in tr if not r["owner_name"].startswith("Peterman")})
    top = max(abs(y) for _, y, _ in ev) * 1.15
    a2.plot(oth, [top] * len(oth), "v", color=ORANGE, ms=7, mfc="white", mew=1.5, label="other insiders' purchases")
    a2.plot(pet, [top] * len(pet), "v", color=ORANGE, ms=8, label="Peterman's purchases")
    a2.axvspan(D("2024-03-01"), D("2024-04-05"), color=GRID, zorder=0)
    a2.text(D("2024-03-01"), -top * 1.02, " Mar 2024: big negative 8-Ks,\n no insider trades on Form 4", fontsize=7.5,
            color=TEXT, va="bottom")
    a2.set_ylim(-top * 1.08, top * 1.12)
    a2.set_ylabel("8-K 5-day abnormal return (%)", fontsize=9, color=TEXT)
    a2.set_title("Comtech, 2023-2024: 8-K moves (blue = material) and insider buys", loc="left",
                 fontsize=10, color=TEXT)
    a2.xaxis.set_major_formatter(mdates.DateFormatter("%b %y"))
    a2.legend(loc="upper left", bbox_to_anchor=(0, 0.89), frameon=False, fontsize=8)
    style(a2)
    fig.suptitle("Phase 5f: what InsiderWatch can see in two SEC cases", x=0.01, ha="left", fontsize=11, color=TEXT)
    fig.tight_layout(rect=(0, 0, 1, 0.95))
    fig.savefig(out, dpi=150)
    print(f"wrote {out}")


if __name__ == "__main__":
    main()
