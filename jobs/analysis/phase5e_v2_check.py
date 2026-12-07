"""Phase 5e Steps 3-4 checks on gold/alerts_v2.

1. Phase 5c placebo (clustered, 100 seeds) for strong-alert trades under v1 and v2, and for the trades that are
   new / removed in v2. Caveat: v1 strong alerts need rs_event = 40 (material 8-K in the trade's direction), so
   their real direction match is ~100% by construction; the comparison is descriptive, not a test of skill.
2. Peizer's Ontrak sales (owner_cik 904534, issuer_cik 1136174) under v1 and v2 -> peizer_v1_v2.csv.

  IW_RUN=full PYTHONPATH=~/iw_pylibs spark-submit --master yarn --deploy-mode client --driver-memory 1g \
    --executor-memory 4g --num-executors 4 --py-files config.py,jobs/returns.py,jobs/analysis/placebo.py \
    jobs/analysis/phase5e_v2_check.py --out ~/iw_phase5e/v2
"""
import argparse
import json
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import config
from placebo import SEEDS, cells, compare, link_table, metrics, placebo_days, trades_table
from returns import calendar

PEIZER, ONTRAK = 904534, 1136174
GROUPS = {"strong v1": ("s1", "1"), "strong v2": ("s2", "1"), "strong in both": ("s12", "1|1"),
          "new in v2": ("s12", "0|1"), "removed in v2": ("s12", "1|0"), "all trades": (None, None)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.expanduser("~/iw_phase5e/v2"))
    out = ap.parse_args().out
    os.makedirs(out, exist_ok=True)
    spark = (SparkSession.builder.appName("insiderwatch-phase5e-v2-check")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    cal, day0, _, _ = calendar(spark)
    n_days = cal.count()

    v2 = spark.read.parquet(f"{config.HDFS_GOLD}/alerts_v2")
    p = (v2.where((F.col("owner_cik") == PEIZER) & (F.col("issuer_cik") == ONTRAK) & (F.col("trans_code") == "S"))
         .select("trans_date", "accession_number", "trans_sk", "shares", "value", "plan_text", "aff_10b5_1", "plan_adopt_date",
                 "plan_date_kind", "plan_age_days", "young_plan", "days_to_event", "event_filing_date", "event_items",
                 "materiality_unknown", "rs_event_v1", "rs_event", "rs_10b5_1_v1", "rs_10b5_1", "rs_young_plan",
                 "rule_score_v1", "rule_score", "ml_score", "strong_alert_v1", "strong_alert")
         .orderBy("trans_date", "trans_sk").toPandas())
    p.to_csv(f"{out}/peizer_v1_v2.csv", index=False)
    print(f"Peizer Ontrak sale lots: {len(p)}")

    s = v2.select("accession_number", "trans_sk", F.col("strong_alert_v1").cast("int").cast("string").alias("s1"),
                  F.col("strong_alert").cast("int").cast("string").alias("s2"))
    t = trades_table(spark, cal, day0, n_days, "cluster").join(s, ["accession_number", "trans_sk"], "left") \
        .fillna("0", ["s1", "s2"]).cache()
    link, _, _ = link_table(spark, day0, t.select("issuer_cik").distinct())
    link = link.cache()
    dims = ["s1", "s2", "trans_code"]
    real = cells(t.join(link, ["issuer_cik", "d0"], "left").withColumn("seed", F.lit(-1)), "seed", dims).toPandas()
    plac = cells(placebo_days(t, (0, SEEDS - 1), ["issuer_cik", *dims]).join(link, ["issuer_cik", "d0"], "left"),
                 "seed", dims).toPandas()
    spark.stop()

    res = {}
    for df in (real, plac):
        df["s12"] = df["s1"] + "|" + df["s2"]
    for name, (dim, val) in GROUPS.items():
        try:
            res[name] = compare(metrics(real, dim, val), metrics(plac, dim, val))
        except (IndexError, ValueError) as e:
            res[name] = {"error": str(e), "n": int(real[real[dim] == val].n.sum()) if dim else None}
    with open(f"{out}/results.json", "w") as f:
        json.dump(res, f, indent=1)
    for name, r in res.items():
        if "error" in r:
            print(f"{name:15s} n={r['n']} ({r['error']})")
            continue
        d, h = r["dm_rate"], r["hit_rate"]
        print(f"{name:15s} n={r['n']:>9,} hits={r['hits']:>6,} hit_rate={100 * h['real']:.2f}%/{100 * h['placebo_mean']:.2f}% "
              f"dm={100 * d['real']:.2f}%/{100 * d['placebo_mean']:.2f}% edge={100 * (d['real'] - d['placebo_mean']):+.2f} "
              f"z={(d['z'] or 0):+.1f}")


if __name__ == "__main__":
    main()
