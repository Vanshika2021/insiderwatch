"""Phase 5a: do opportunistic insiders' trades predict returns better than routine ones'?

On gold/alerts (IW_RUN=full for 2015-2025), trades in 2018..2025 labelled routine or opportunistic
(price/value outliers are already excluded from alerts). For P and S separately, compare the labels on
ar_20 and ar_60 (winsorized at 1/99% in alerts): n, mean, median; opportunistic - routine difference
with a 95% bootstrap CI that resamples insiders (all of an insider's trades together, since one
insider can have hundreds of trades); and a trade-level Mann-Whitney U p-value. Repeated per year
and for two robustness subsets. Writes results.json, tables.md and chart.png to --out.

  IW_RUN=full PYTHONPATH=~/iw_pylibs:~/iw_plotlibs spark-submit --master yarn --deploy-mode client \
    --driver-memory 1g --executor-memory 4g --num-executors 4 --py-files config.py \
    jobs/analysis/replication.py --out ~/iw_phase5a
"""
import argparse
import json
import os

import numpy as np
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from scipy.stats import mannwhitneyu

import config

YEARS = (2018, 2025)
LABELS = ["routine", "opportunistic"]
HORIZONS = ["ar_20", "ar_60"]
B = 1000
SEED = 42


class Group:
    """One sample's trades, grouped by insider so a bootstrap draw takes whole insiders."""

    def __init__(self, df, col):
        d = df[["owner_cik", col]].dropna().sort_values("owner_cik")
        self.values = d[col].to_numpy()
        _, self.starts, self.counts = np.unique(d["owner_cik"].to_numpy(), return_index=True, return_counts=True)
        self.n, self.k = len(self.values), len(self.counts)

    def draw(self, rng):
        pick = rng.integers(0, self.k, self.k)
        cnt, st = self.counts[pick], self.starts[pick]
        # indices of every trade of every picked insider, without a Python loop
        idx = np.repeat(st - np.cumsum(cnt) + cnt, cnt) + np.arange(cnt.sum())
        return self.values[idx]


def compare(df, col, rng):
    """Routine vs opportunistic on one horizon: stats, bootstrap CIs and Mann-Whitney p."""
    g = {lab: Group(df[df.label == lab], col) for lab in LABELS}
    out = {"horizon": col}
    for lab in LABELS:
        v = g[lab].values
        out[lab] = {"n": int(g[lab].n), "insiders": int(g[lab].k),
                    "mean": float(v.mean()) if len(v) else None, "median": float(np.median(v)) if len(v) else None}
    if min(g[lab].k for lab in LABELS) < 2:
        out["diff"] = None
        return out
    boot = {lab: {"mean": np.empty(B), "median": np.empty(B)} for lab in LABELS}
    for b in range(B):
        for lab in LABELS:
            s = g[lab].draw(rng)
            boot[lab]["mean"][b], boot[lab]["median"][b] = s.mean(), np.median(s)
    o, r = g["opportunistic"].values, g["routine"].values
    out["diff"] = {}
    for stat in ["mean", "median"]:
        d = boot["opportunistic"][stat] - boot["routine"][stat]
        out["diff"][stat] = {"est": out["opportunistic"][stat] - out["routine"][stat],
                             "ci": [float(np.percentile(d, 2.5)), float(np.percentile(d, 97.5))]}
        for lab in LABELS:
            out[lab][f"{stat}_ci"] = [float(np.percentile(boot[lab][stat], 2.5)),
                                      float(np.percentile(boot[lab][stat], 97.5))]
    out["mwu_p"] = float(mannwhitneyu(o, r, alternative="two-sided").pvalue)
    return out


def table(df, rng, by=None, horizons=HORIZONS):
    rows = []
    groups = [((), df)] if by is None else [((k,), d) for k, d in sorted(df.groupby(by))]
    for key, d in groups:
        for code in ["P", "S"]:
            for col in horizons:
                rows.append({"key": list(key), "trans_code": code, **compare(d[d.trans_code == code], col, rng)})
    return rows


def horizon_name(col):
    """ar_20 -> "+20d"; ar_ew_60 -> "ew +60d"."""
    parts = col.split("_")
    return f"+{parts[-1]}d" if len(parts) == 2 else f"{parts[1]} +{parts[-1]}d"


def pct(x, d=2):
    return "–" if x is None else f"{100 * x:+.{d}f}%"


def md(rows, title, key_name=None):
    head = ([key_name] if key_name else []) + ["P/S", "Horizon", "n routine (insiders)", "n opp. (insiders)",
            "mean routine", "mean opp.", "Δ mean [95% CI]", "median routine", "median opp.",
            "Δ median [95% CI]", "MWU p"]
    lines = [f"### {title}", "", "| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    for r in rows:
        rt, op, d = r["routine"], r["opportunistic"], r["diff"]
        ci = lambda s: "–" if d is None else f"{pct(d[s]['est'])} [{pct(d[s]['ci'][0])}, {pct(d[s]['ci'][1])}]"
        cells = ([str(r["key"][0])] if key_name else []) + [
            r["trans_code"], horizon_name(r["horizon"]),
            f"{rt['n']:,} ({rt['insiders']:,})", f"{op['n']:,} ({op['insiders']:,})",
            pct(rt["mean"]), pct(op["mean"]), ci("mean"), pct(rt["median"]), pct(op["median"]), ci("median"),
            "–" if d is None else (f"{r['mwu_p']:.1e}" if r["mwu_p"] < 0.001 else f"{r['mwu_p']:.3f}")]
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines) + "\n"


def chart(main_rows, path):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    # Reference palette (dataviz skill), validated: routine = slot 1 blue, opportunistic = slot 2 orange.
    colors = {"routine": "#2a78d6", "opportunistic": "#eb6834"}
    surface, ink, ink2, grid = "#fcfcfb", "#0b0b0b", "#52514e", "#e4e3df"
    rows = {r["trans_code"]: r for r in main_rows if r["horizon"] == "ar_60"}
    fig, ax = plt.subplots(figsize=(7.2, 4.4), dpi=200)
    fig.patch.set_facecolor(surface)
    ax.set_facecolor(surface)
    width, x0 = 0.36, {"P": 0, "S": 1}
    lows, highs = [], []
    for i, lab in enumerate(LABELS):
        for code in ["P", "S"]:
            r = rows[code][lab]
            x = x0[code] + (i - 0.5) * (width + 0.02)
            y, (lo, hi) = 100 * r["median"], (100 * r["median_ci"][0], 100 * r["median_ci"][1])
            ax.bar(x, y, width, color=colors[lab], label=lab.capitalize() if code == "P" else None, zorder=2)
            ax.errorbar(x, y, yerr=[[y - lo], [hi - y]], fmt="none", ecolor=ink, elinewidth=1.2, capsize=4, zorder=3)
            ax.annotate(f"{y:+.1f}%", (x, hi if y >= 0 else lo), xytext=(0, 5 if y >= 0 else -6),
                        textcoords="offset points", ha="center", va="bottom" if y >= 0 else "top",
                        fontsize=8.5, color=ink)
            lows.append(min(lo, 0)), highs.append(max(hi, 0))
    pad = 0.12 * (max(highs) - min(lows))
    ax.set_ylim(min(lows) - pad, max(highs) + pad)  # room for the value labels beyond the whiskers
    ax.axhline(0, color=ink2, linewidth=0.8, zorder=1)
    ax.set_xticks([0, 1], ["Purchases (P)", "Sales (S)"], color=ink, fontsize=10)
    ax.set_ylabel("Median 60-day abnormal return vs SPY (%)", color=ink2, fontsize=9)
    ax.tick_params(axis="y", colors=ink2, labelsize=8.5)
    ax.tick_params(axis="x", length=0)
    ax.yaxis.grid(True, color=grid, linewidth=0.6, zorder=0)
    for side in ["top", "right", "left"]:
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(grid)
    ax.set_title("Opportunistic vs routine insider trades, 2018–2025", color=ink, fontsize=11.5, loc="left", pad=40)
    ax.text(0, 1.10, "Median ar_60 with 95% bootstrap CI (insiders resampled, 1,000 draws)",
            transform=ax.transAxes, color=ink2, fontsize=8.5)
    ax.legend(frameon=False, fontsize=9, loc="lower left", bbox_to_anchor=(0, 1.0), ncol=2,
              labelcolor=ink, handlelength=1.2, borderaxespad=0.2)
    fig.tight_layout()
    fig.savefig(path, facecolor=surface)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.expanduser("~/iw_phase5a"))
    out = ap.parse_args().out
    os.makedirs(out, exist_ok=True)

    spark = (SparkSession.builder.appName("insiderwatch-phase5a")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    a = (spark.read.parquet(f"{config.HDFS_GOLD}/alerts")
         .where(~F.col("price_flag").isin("price_outlier", "value_outlier"))
         .withColumn("year", F.year("trans_date"))
         .where(F.col("year").between(*YEARS) & F.col("label").isin(LABELS))
         .select("owner_cik", "owner_role", "trans_code", "year", "label", "aff_10b5_1", *HORIZONS))
    df = a.toPandas()
    spark.stop()
    print(f"rows: {len(df):,} | insiders: {df.owner_cik.nunique():,} | from {config.HDFS_GOLD}/alerts")

    rng = np.random.default_rng(SEED)
    res = {"source": f"{config.HDFS_GOLD}/alerts", "years": YEARS, "B": B, "seed": SEED, "rows": len(df),
           "main": table(df, rng),
           "by_year": table(df, rng, by="year"),
           "no_10b5_1": table(df[df.aff_10b5_1 != True], rng),  # noqa: E712 (null = before 2023, kept)
           "officer_director": table(df[df.owner_role.isin(["officer", "director"])], rng)}
    with open(f"{out}/results.json", "w") as f:
        json.dump(res, f, indent=1)
    with open(f"{out}/tables.md", "w") as f:
        f.write(md(res["main"], "Main: 2018–2025"))
        f.write("\n" + md(res["by_year"], "By year", key_name="Year"))
        f.write("\n" + md(res["no_10b5_1"], "Robustness (a): excluding aff_10b5_1 = true"))
        f.write("\n" + md(res["officer_director"], "Robustness (b): officers and directors only"))
    chart(res["main"], f"{out}/chart.png")
    print(open(f"{out}/tables.md").read())


if __name__ == "__main__":
    main()
