"""Phase 5e Step 2: does 10b5-1 plan age matter? Placebo test per plan-age bucket.

Trades as in Phase 5c/5d (clustered draws, 100 seeds, jobs/analysis/placebo.py). Plan = gold/plan_flags.plan_text;
age from gold/plan_age. Buckets: plan <30, 30-89, 90-179, 180+ days; plan without a parsed date; non-plan.
Per bucket:
  - trade-weighted direction match, real vs placebo (edge, z = edge / placebo SD), as in 5c/5d
  - issuers: distinct issuers among the real hits, top-1 / top-3 issuer share of hits
  - issuer-weighted direction match: mean over issuers (with >= 1 hit) of the issuer's direction-match rate,
    real vs the same statistic per placebo seed (edge, z), so one company counts once
  - issuer-bootstrap 95% CI of the paired issuer edge: per issuer, real rate - its placebo rate (all seeds pooled)
Writes results.json, real_cells.csv, placebo_cells.csv, issuer_cells.csv and chart.png to --out.

  IW_RUN=full PYTHONPATH=~/iw_pylibs:~/iw_plotlibs spark-submit --master yarn --deploy-mode client \
    --driver-memory 1g --executor-memory 4g --num-executors 4 --py-files config.py,jobs/returns.py,jobs/analysis/placebo.py \
    jobs/analysis/phase5e_plan_age.py --out ~/iw_phase5e
"""
import argparse
import json
import os

import numpy as np
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import config
from placebo import SEEDS, cells, compare, link_table, metrics, placebo_days, trades_table
from returns import calendar

BUCKETS = ["plan <30d", "plan 30-89d", "plan 90-179d", "plan 180d+", "plan, no date", "non-plan"]
DIMS = ["bucket", "period", "trans_code"]
RULE_DATE = "2023-04-01"
BOOT = 2000


def bucket_col():
    a = F.col("plan_age_days")
    return (F.when(~F.col("plan_text"), "non-plan").when(a.isNull(), "plan, no date")
            .when(a < 30, BUCKETS[0]).when(a < 90, BUCKETS[1]).when(a < 180, BUCKETS[2]).otherwise(BUCKETS[3]))


def issuer_hits(linked, seed_col):
    """(seed, bucket, issuer_cik) -> hits, direction matches; hits only (material linked 8-K)."""
    dm = ((F.col("trans_code") == "P") & (F.col("ar5") > 0)) | ((F.col("trans_code") == "S") & (F.col("ar5") < 0))
    return (linked.where(F.coalesce(F.col("material"), F.lit(False)))
            .groupBy(seed_col, "bucket", "issuer_cik").agg(F.count("*").alias("hits"), F.sum(dm.cast("long")).alias("dm")))


def issuer_stats(ri, pi, bucket, rng):
    r = ri[ri.bucket == bucket].copy()
    p = pi[pi.bucket == bucket].copy()
    r["rate"], p["rate"] = r.dm / r.hits, p.dm / p.hits
    real_iw = float(r.rate.mean())
    plac_iw = p.groupby("seed").rate.mean().reindex(range(SEEDS)).dropna()
    hits = r.sort_values("hits", ascending=False)
    pooled = p.groupby("issuer_cik")[["hits", "dm"]].sum()
    paired = r.set_index("issuer_cik").join(pooled.dm.div(pooled.hits).rename("prate"), how="inner")
    e = (paired.rate - paired.prate).to_numpy()
    boot = [rng.choice(e, len(e)).mean() for _ in range(BOOT)] if len(e) > 1 else [np.nan]
    sd = float(plac_iw.std(ddof=1))
    return {"issuers_with_hits": int(len(r)), "top1_share": float(hits.hits.iloc[0] / hits.hits.sum()) if len(r) else None,
            "top3_share": float(hits.hits.iloc[:3].sum() / hits.hits.sum()) if len(r) else None,
            "top3_ciks": [int(c) for c in hits.issuer_cik.iloc[:3]],
            "iw_real": real_iw, "iw_placebo_mean": float(plac_iw.mean()), "iw_edge": real_iw - float(plac_iw.mean()),
            "iw_sd": sd, "iw_z": (real_iw - float(plac_iw.mean())) / sd if sd > 0 else None,
            "paired_issuers": int(len(e)), "paired_edge": float(e.mean()) if len(e) else None,
            "paired_ci": [float(np.nanpercentile(boot, 2.5)), float(np.nanpercentile(boot, 97.5))]}


def chart(res, path):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    # Reference palette (dataviz skill), validated: trade-weighted = slot 1 blue, issuer-weighted = slot 2 orange.
    blue, orange, surface, ink, ink2, grid = "#2a78d6", "#eb6834", "#fcfcfb", "#0b0b0b", "#52514e", "#e4e3df"
    fig, ax = plt.subplots(figsize=(7.8, 4.6), dpi=200)
    fig.patch.set_facecolor(surface)
    ax.set_facecolor(surface)
    x = np.arange(len(BUCKETS))
    tw = [100 * (res[b]["dm_rate"]["real"] - res[b]["dm_rate"]["placebo_mean"]) for b in BUCKETS]
    tw_err = [100 * 1.96 * res[b]["dm_rate"]["sd"] for b in BUCKETS]
    iw = [100 * res[b]["issuer"]["paired_edge"] for b in BUCKETS]
    iw_lo = [100 * res[b]["issuer"]["paired_ci"][0] for b in BUCKETS]
    iw_hi = [100 * res[b]["issuer"]["paired_ci"][1] for b in BUCKETS]
    ax.errorbar(x - 0.12, tw, yerr=tw_err, fmt="o", color=blue, ecolor=blue, elinewidth=1.4, capsize=3, markersize=7,
                label="Trade-weighted (±1.96 placebo SD)")
    ax.errorbar(x + 0.12, iw, yerr=[np.array(iw) - iw_lo, np.array(iw_hi) - iw], fmt="s", color=orange, ecolor=orange,
                elinewidth=1.4, capsize=3, markersize=6.5, label="Issuer-weighted (issuer bootstrap 95% CI)")
    ax.axhline(0, color=ink2, linewidth=0.8)
    ax.axvline(3.5, color=grid, linewidth=1, linestyle=(0, (3, 3)))
    names = [b.replace("plan ", "") if b.startswith("plan ") and "no date" not in b else b for b in BUCKETS]
    ax.set_xticks(x, [f"{n}\n{res[b]['hits']:,} hits\n{res[b]['issuer']['issuers_with_hits']:,} issuers"
                      for n, b in zip(names, BUCKETS)], color=ink, fontsize=7.8)
    ax.tick_params(axis="x", length=0, pad=6)
    ax.tick_params(colors=ink2, labelsize=8.5)
    ax.set_ylabel("Direction-match edge over placebo (pp)", color=ink2, fontsize=9)
    ax.yaxis.grid(True, color=grid, linewidth=0.6)
    ax.set_axisbelow(True)
    for side in ["top", "right", "left"]:
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_visible(False)
    ax.set_title("Timing edge before material 8-Ks, by 10b5-1 plan age", color=ink, fontsize=11.5, loc="left", pad=30)
    ax.text(0, 1.035, "Plan age = trade date − plan adoption (or latest amendment) date from Form 4 footnotes; 2015–2025",
            transform=ax.transAxes, color=ink2, fontsize=8.2)
    ax.legend(frameon=False, fontsize=8.3, loc="upper right", labelcolor=ink)
    fig.subplots_adjust(bottom=0.2)
    fig.tight_layout()
    fig.savefig(path, facecolor=surface)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.expanduser("~/iw_phase5e"))
    ap.add_argument("--chart-only", action="store_true", help="redraw chart.png from results.json, no Spark")
    args = ap.parse_args()
    out = args.out
    os.makedirs(out, exist_ok=True)
    if args.chart_only:
        with open(f"{out}/results.json") as f:
            chart(json.load(f), f"{out}/chart.png")
        return
    spark = (SparkSession.builder.appName("insiderwatch-phase5e-plan-age")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    cal, day0, _, _ = calendar(spark)
    n_days = cal.count()

    flags = spark.read.parquet(f"{config.HDFS_GOLD}/plan_flags").select("accession_number", "trans_sk", "plan_text")
    age = spark.read.parquet(f"{config.HDFS_GOLD}/plan_age").select("accession_number", "trans_sk", "plan_age_days")
    t = (trades_table(spark, cal, day0, n_days, "cluster")
         .join(flags, ["accession_number", "trans_sk"], "left").fillna(False, ["plan_text"])
         .join(age, ["accession_number", "trans_sk"], "left")
         .withColumn("bucket", bucket_col())
         .withColumn("period", F.when(F.col("trans_date") >= RULE_DATE, "after").otherwise("before"))
         .cache())
    link, _, _ = link_table(spark, day0, t.select("issuer_cik").distinct())
    link = link.cache()
    print(f"trades: {t.count():,}")
    t.groupBy("bucket", "period").count().orderBy("bucket", "period").show()

    real_l = t.join(link, ["issuer_cik", "d0"], "left").withColumn("seed", F.lit(-1))
    real = cells(real_l, "seed", DIMS).toPandas()
    ri = issuer_hits(real_l, "seed").toPandas()
    p = placebo_days(t, (0, SEEDS - 1), ["issuer_cik", *DIMS]).join(link, ["issuer_cik", "d0"], "left")
    p = p.cache()
    plac = cells(p, "seed", DIMS).toPandas()
    pi = issuer_hits(p, "seed").toPandas()
    names = {r.issuer_cik: r.issuer_name for r in spark.read.parquet(f"{config.HDFS_SILVER}/silver_trades")
             .groupBy("issuer_cik").agg(F.max("issuer_name").alias("issuer_name")).collect()}
    spark.stop()

    rng = np.random.default_rng(42)
    res = {}
    for b in BUCKETS:
        res[b] = compare(metrics(real, "bucket", b), metrics(plac, "bucket", b))
        res[b]["issuer"] = issuer_stats(ri, pi, b, rng)
        res[b]["issuer"]["top3_names"] = [names.get(c) for c in res[b]["issuer"]["top3_ciks"]]
        for per in ["before", "after"]:
            r, q = real[real.bucket == b], plac[plac.bucket == b]
            if (r.period == per).any() and r[r.period == per].hits.sum() > 0:
                try:
                    res[b][per] = compare(metrics(r, "period", per), metrics(q, "period", per))
                except (IndexError, ValueError):
                    pass
        for code in ["P", "S"]:
            r, q = real[real.bucket == b], plac[plac.bucket == b]
            if (r.trans_code == code).any() and r[r.trans_code == code].hits.sum() > 0:
                try:
                    res[b][code] = compare(metrics(r, "trans_code", code), metrics(q, "trans_code", code))
                except (IndexError, ValueError):
                    pass
    with open(f"{out}/results.json", "w") as f:
        json.dump(res, f, indent=1)
    real.to_csv(f"{out}/real_cells.csv", index=False)
    plac.to_csv(f"{out}/placebo_cells.csv", index=False)
    ri.assign(names=ri.issuer_cik.map(names)).to_csv(f"{out}/issuer_cells_real.csv", index=False)
    pi.to_csv(f"{out}/issuer_cells_placebo.csv", index=False)
    chart(res, f"{out}/chart.png")
    for b in BUCKETS:
        d, i = res[b]["dm_rate"], res[b]["issuer"]
        print(f"{b:14s} n={res[b]['n']:>9,} hits={res[b]['hits']:>6,} real={100 * d['real']:.2f}% plac={100 * d['placebo_mean']:.2f}% "
              f"edge={100 * (d['real'] - d['placebo_mean']):+.2f} z={(d['z'] or 0):+.1f} | issuers={i['issuers_with_hits']:,} "
              f"top1={100 * (i['top1_share'] or 0):.0f}% top3={100 * (i['top3_share'] or 0):.0f}% {i['top3_names']} | "
              f"IW edge={100 * i['iw_edge']:+.2f} z={(i['iw_z'] or 0):+.1f} | paired={100 * (i['paired_edge'] or 0):+.2f} "
              f"CI=[{100 * i['paired_ci'][0]:+.2f}, {100 * i['paired_ci'][1]:+.2f}]")


if __name__ == "__main__":
    main()
