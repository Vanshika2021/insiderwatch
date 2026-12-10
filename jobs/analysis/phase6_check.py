"""Phase 6 checks on gold/phase6/predictions (test split, purged rows dropped):
  1. concentration of each model's top 1% / 5% by issuer (are the top ranks a few big multi-lot filings?)
  2. metrics with one row per (issuer, trans_date, P/S) cluster: max score, label = any lot labelled
     (several lots / insiders on one day share one outcome, as in the Phase 5c clustered placebo)

  IW_RUN=full spark-submit ... --py-files config.py,jobs/returns.py,jobs/analysis/phase6_model.py \
    jobs/analysis/phase6_check.py --out ~/iw_phase6
"""
import argparse
import json
import math
import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

import config
from phase6_model import CURVE, TOP, evaluate

SCORES = ["p_gbt", "p_lr", "rule_score_v1", "ml_score_f", "rule_tradetime"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    spark = SparkSession.builder.appName("insiderwatch-phase6-check").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    p = (spark.read.parquet(f"{config.HDFS_GOLD}/phase6/predictions").where((F.col("split") == "test") & ~F.col("purged"))
         .withColumn("ml_score_f", F.coalesce("ml_score", F.lit(-1.0))).cache())
    names = spark.read.parquet(f"{config.HDFS_GOLD}/alerts_v2").select("issuer_cik", "issuer_name").dropDuplicates(["issuer_cik"])
    n = p.count()
    res = {"n": n, "concentration": {}}

    for s in ["p_gbt", "p_lr"]:
        w = Window.orderBy(F.desc(s), F.xxhash64("accession_number", "trans_sk", F.lit(42)))
        r = p.withColumn("rk", F.row_number().over(w))
        res["concentration"][s] = {}
        for q in TOP:
            top = r.where(F.col("rk") <= math.ceil(q * n)).cache()
            k = top.count()
            by = (top.groupBy("issuer_cik").agg(F.count("*").alias("n"), F.avg("label").alias("prec"))
                  .join(names, "issuer_cik", "left").orderBy(F.desc("n")))
            rows = by.limit(5).collect()
            res["concentration"][s][str(q)] = {
                "rows": k, "issuers": by.count(),
                "filings": top.select("accession_number").distinct().count(),
                "clusters": top.select("issuer_cik", "trans_date", "trans_code").distinct().count(),
                "top5": [{"issuer": x.issuer_name, "n": x.n, "share": x.n / k, "prec": x.prec} for x in rows]}
            print(f"{s} top {q:.0%}: {k:,} rows, {res['concentration'][s][str(q)]['issuers']:,} issuers, "
                  f"{res['concentration'][s][str(q)]['clusters']:,} clusters")
            for x in rows:
                print(f"   {x.issuer_name[:40]:40s} {x.n:6,} ({x.n / k:.1%})  precision {x.prec:.3f}")

    c = (p.groupBy("issuer_cik", "trans_date", "trans_code")
         .agg(*[F.max(s).alias(s) for s in SCORES], F.max("label").alias("label"), F.count("*").alias("lots"),
              F.min("accession_number").alias("accession_number"), F.min("trans_sk").alias("trans_sk")).cache())
    print(f"\n== test, clustered by (issuer, day, P/S): {c.count():,} clusters from {n:,} trades")
    base, m = evaluate(c, SCORES)
    res["clustered"] = {"n": c.count(), "base_rate": base, "metrics": m}

    os.makedirs(args.out, exist_ok=True)
    with open(os.path.join(args.out, "check.json"), "w") as fh:
        json.dump(res, fh, indent=1, default=str)
    with open(os.path.join(args.out, "curve_clustered.csv"), "w") as fh:
        fh.write("score,top_frac,precision\n")
        for s in SCORES:
            for q, v in m[s]["curve"].items():
                fh.write(f"{s},{q},{v}\n")
    spark.stop()


if __name__ == "__main__":
    main()
