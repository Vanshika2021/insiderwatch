"""Proposal evaluation: are flagged trades followed by larger moves (in the trade's direction) than all other
trades?

Trades: gold/alerts_v2 (2015-2025, price/value outliers excluded) joined to gold/trade_returns for the
equal-weighted and market-model benchmarks. Flags as in jobs/analysis/summary_counts.py: `strong` (v2 strong
alert) and `proposal_flag` (material 8-K + direction match + opportunistic insider).
Signed return = ar for purchases, -ar for sales, so positive = the trade was on the right side.
Measures: ar_5 / ar_20 / ar_60 vs SPY (winsorized in alerts), ar_ew_60 and ar_mm_60 (winsorized here), and
ar_60_ex_event = ar_60 - the linked 8-K's own [−1, +5] move (event_ar_5; 0 when no 8-K or no price).
Caveat: both flags *require* a material 8-K in the trade's direction within 30 trading days, and that move
sits inside the 20- and 60-day windows, so flagged > other is partly built in; ar_60_ex_event is the less
circular comparison. Means with a 95% CI from a bootstrap that resamples insiders jointly across the two
groups (jobs/analysis/phase5g_plan_returns.joint_boot); medians from Spark. Writes results.json to --out.

  IW_RUN=full PYTHONPATH=~/iw_pylibs spark-submit --master yarn --deploy-mode client --driver-memory 1g \
    --executor-memory 4g --num-executors 4 \
    --py-files config.py,jobs/returns.py,jobs/analysis/placebo.py,jobs/analysis/phase5e_plan_age.py,jobs/analysis/phase5g_plan_returns.py,jobs/analysis/summary_counts.py \
    jobs/analysis/flag_returns.py --out ~/iw_eval
"""
import argparse
import json
import os

import numpy as np
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import config
from phase5g_plan_returns import WINSOR, contrasts, joint_boot, winsor
from summary_counts import flag_columns

FLAGS = ["strong", "proposal_flag"]
MEASURES = ["ar_5", "ar_20", "ar_60", "ar_ew_60", "ar_mm_60", "ar_60_ex_event"]
SEED = 42


def signed(col):
    return F.when(F.col("trans_code") == "P", F.col(col)).otherwise(-F.col(col))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.expanduser("~/iw_eval"))
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    spark = (SparkSession.builder.appName("insiderwatch-flag-returns")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    tr = spark.read.parquet(f"{config.HDFS_GOLD}/trade_returns").select("accession_number", "trans_sk", "ar_ew_60", "ar_mm_60")
    df = (flag_columns(spark.read.parquet(f"{config.HDFS_GOLD}/alerts_v2"))
          .where(F.year("trans_date").between(config.START_YEAR, config.END_YEAR))
          .join(tr, ["accession_number", "trans_sk"], "left"))
    bounds = {h: df.approxQuantile(h, list(WINSOR), 0.0001) for h in ["ar_ew_60", "ar_mm_60"]}
    df = (df.select("owner_cik", "trans_code", *FLAGS, "ar_5", "ar_20", "ar_60",
                    *[winsor(h, lo, hi).alias(h) for h, (lo, hi) in bounds.items()],
                    (F.col("ar_60") - F.coalesce("event_ar_5", F.lit(0.0))).alias("ar_60_ex_event"))
          .select("owner_cik", "trans_code", *FLAGS, *[signed(m).alias(m) for m in MEASURES])
          .cache())

    rng = np.random.default_rng(SEED)
    res = {"source": config.HDFS_GOLD, "winsor_bounds": bounds, "flags": {}}
    for flag in FLAGS:
        res["flags"][flag] = {}
        g = F.when(F.col(flag), "flagged").otherwise("other")
        for code in ["all", "P", "S"]:
            d = df if code == "all" else df.where(F.col("trans_code") == code)
            d = d.withColumn("cell", g)
            agg = (d.groupBy("owner_cik", "cell")
                   .agg(*[F.count(m).alias(f"n_{m}") for m in MEASURES], *[F.sum(m).alias(f"s_{m}") for m in MEASURES])
                   .toPandas())
            med = {r.cell: r for r in d.groupBy("cell").agg(
                *[F.percentile_approx(m, 0.5, 10000).alias(m) for m in MEASURES]).collect()}
            out = {}
            for m in MEASURES:
                names, est, boot = joint_boot(agg.owner_cik.to_numpy(), agg.cell.tolist(), agg[f"s_{m}"].to_numpy(),
                                              agg[f"n_{m}"].to_numpy(), rng)
                cells = {n: {"n": int(agg[agg.cell == n][f"n_{m}"].sum()), "mean": float(est[i]),
                             "ci": [float(np.nanpercentile(boot[:, i], 2.5)), float(np.nanpercentile(boot[:, i], 97.5))],
                             "median": med[n][m] if n in med else None} for i, n in enumerate(names)}
                out[m] = {"cells": cells, **contrasts(names, est, boot, {"flagged - other": (["flagged"], ["other"])})}
            res["flags"][flag][code] = out
    spark.stop()
    with open(f"{a.out}/flag_returns.json", "w") as f:
        json.dump(res, f, indent=1, default=str)

    pct = lambda x: f"{100 * x:+.2f}%" if x is not None and np.isfinite(x) else "n/a"
    for flag in FLAGS:
        for code in ["all", "P", "S"]:
            for m in MEASURES:
                r = res["flags"][flag][code][m]
                c, o = r["cells"].get("flagged"), r["cells"]["other"]
                diff = r.get("flagged - other")
                print(f"{flag:13s} {code:3s} {m:15s} flagged {pct(c['mean']) if c else 'n/a'} (n={c['n'] if c else 0:,}, "
                      f"med {pct(c['median']) if c else 'n/a'}) | other {pct(o['mean'])} (n={o['n']:,}, med {pct(o['median'])}) | "
                      f"diff {pct(diff['est']) if diff else 'n/a'} [{pct(diff['ci'][0]) if diff else ''}, {pct(diff['ci'][1]) if diff else ''}]")


if __name__ == "__main__":
    main()
