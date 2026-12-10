"""Phase 5f Steps 4-5: validate each change on all trades and recheck the three SEC cases.

Groups of trades (all alerts_5f trades, 2015-2025):
  v2        strong_alert in alerts_v2 (baseline)
  price     strong_alert after the price fix (alerts_5f)
  camp      lot of a camp_strong campaign
  review    lot of a review_young_plan campaign
  new_price / new_camp / new_review: flagged by that change and not by any change before it (v2 -> price -> camp
  -> review), i.e. the extra trades a reviewer would see.
For each group: trades, filings, campaigns, filings per year, and the Phase 5c clustered placebo (100 seeds).
The placebo link table uses event_returns plus event_returns_supplement, so trades that gained prices are judged
with their new materiality.
Cases (jobs/analysis/cases.py windows): before/after scores per case, plus timelines for the chart.

  IW_RUN=full PYTHONPATH=~/iw_pylibs spark-submit ... --py-files config.py,jobs/returns.py,jobs/analysis/placebo.py,\
jobs/ingest_clean.py,jobs/tickers.py,jobs/analysis/cases.py jobs/analysis/phase5f_check.py --out ~/iw_phase5f
"""
import argparse
import json
import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

import config
from cases import CASES
from placebo import LINK_DAYS, SEEDS, cells, compare, event_type, metrics, placebo_days, trades_table
from returns import calendar

CASE_IDS = {"peizer": {"owner_cik": [904534], "issuer_cik": 1136174},
            "peterman": {"owner_cik": [1575173], "issuer_cik": 23197},
            "garelick": {"owner_cik": [1877037], "issuer_cik": 1849635}}
FLAGS = ["v2", "price", "camp", "review", "new_price", "new_camp", "new_review", "any_after"]


def link_table(spark, day0, issuers, er):
    """placebo.link_table with a given event_returns table (cik, accession_number, ar_5, material)."""
    lo, hi = er.approxQuantile("ar_5", [0.01, 0.99], 0.0001)
    ev = (spark.read.parquet(f"{config.HDFS_SILVER}/silver_events")
          .select("cik", "accession_number", "filing_date", F.coalesce("items", F.lit("")).alias("items"))
          .join(issuers.withColumnRenamed("issuer_cik", "cik"), "cik", "left_semi")
          .join(er, ["cik", "accession_number"], "left")
          .join(day0.withColumnRenamed("event_date", "filing_date"), "filing_date").where(F.col("d0").isNotNull())
          .select(F.col("cik").alias("issuer_cik"), F.col("d0").alias("e_d0"), "accession_number",
                  F.coalesce("material", F.lit(False)).alias("material"),
                  F.least(F.greatest("ar_5", F.lit(lo)), F.lit(hi)).alias("ar5"), event_type(F.col("items")).alias("etype")))
    w = Window.partitionBy("issuer_cik", "d0").orderBy(F.desc("material"), "days", "accession_number")
    return (ev.withColumn("days", F.explode(F.sequence(F.lit(1), F.lit(LINK_DAYS))))
            .withColumn("d0", F.col("e_d0") - F.col("days"))
            .withColumn("rn", F.row_number().over(w)).where("rn = 1")
            .select("issuer_cik", "d0", "days", "material", "ar5", "etype"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    out = args.out
    os.makedirs(out, exist_ok=True)
    spark = (SparkSession.builder.appName("insiderwatch-phase5f-check")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    G = config.HDFS_GOLD
    a = spark.read.parquet(f"{G}/alerts_5f").where(F.year("trans_date").between(2015, 2025))
    camp = spark.read.parquet(f"{G}/campaign_alerts")
    lots = spark.read.parquet(f"{G}/campaign_lots")
    i = lambda c: F.coalesce(F.col(c), F.lit(False))
    g = (a.join(lots, ["accession_number", "trans_sk"], "left")
         .join(camp.select("campaign_id", "camp_strong", "review_young_plan", "camp_rule_score", "camp_ml_score",
                           "total_value"), "campaign_id", "left")
         .withColumn("v2", i("strong_alert_v2")).withColumn("price", i("strong_alert"))
         .withColumn("camp", i("camp_strong")).withColumn("review", i("review_young_plan"))
         .withColumn("new_price", F.col("price") & ~F.col("v2"))
         .withColumn("new_camp", F.col("camp") & ~F.col("price") & ~F.col("v2"))
         .withColumn("new_review", F.col("review") & ~F.col("camp") & ~F.col("price") & ~F.col("v2"))
         .withColumn("any_after", F.col("price") | F.col("camp") | F.col("review"))
         .withColumn("year", F.year("trans_date"))).cache()

    res = {"counts": {}, "per_year": {}}
    n_years = 11
    for f in FLAGS:
        s = g.where(F.col(f))
        r = s.agg(F.count("*").alias("trades"),
                  F.countDistinct("owner_cik", "issuer_cik", "accession_number").alias("filings"),
                  F.countDistinct("campaign_id").alias("campaigns"), F.sum("value").alias("value")).first().asDict()
        r["filings_per_year"] = r["filings"] / n_years
        res["counts"][f] = r
        res["per_year"][f] = {int(x.year): x.filings for x in
                              s.groupBy("year").agg(F.countDistinct("owner_cik", "issuer_cik", "accession_number")
                                                    .alias("filings")).collect()}
        print(f"{f:11s} {r}")
    res["counts"]["all"] = {"trades": g.count(),
                            "filings": g.select("owner_cik", "issuer_cik", "accession_number").distinct().count()}
    removed = g.where(F.col("v2") & ~F.col("price")).count()
    res["counts"]["removed_by_price_fix"] = removed

    # placebo (clustered), with materiality from event_returns + event_returns_supplement
    cal, day0, _, _ = calendar(spark)
    n_days = cal.count()
    er = (spark.read.parquet(f"{G}/event_returns").select("cik", "accession_number", "ar_5", "material")
          .unionByName(spark.read.parquet(f"{G}/event_returns_supplement").select("cik", "accession_number", "ar_5", "material")))
    fl = g.select("accession_number", "trans_sk", *[F.col(f).cast("int").cast("string").alias(f) for f in FLAGS])
    t = trades_table(spark, cal, day0, n_days, "cluster").join(fl, ["accession_number", "trans_sk"], "left") \
        .fillna("0", FLAGS).cache()
    link = link_table(spark, day0, t.select("issuer_cik").distinct(), er).cache()
    real = cells(t.join(link, ["issuer_cik", "d0"], "left").withColumn("seed", F.lit(-1)), "seed", FLAGS).toPandas()
    plac = cells(placebo_days(t, (0, SEEDS - 1), ["issuer_cik", "trans_code", *FLAGS]).join(link, ["issuer_cik", "d0"], "left"),
                 "seed", FLAGS).toPandas()
    res["placebo"] = {}
    for f in FLAGS + ["all"]:
        dim, val = (None, None) if f == "all" else (f, "1")
        try:
            res["placebo"][f] = compare(metrics(real, dim, val), metrics(plac, dim, val))
        except (IndexError, ValueError, KeyError) as e:
            res["placebo"][f] = {"error": str(e)}
        r = res["placebo"][f]
        if "dm_rate" in r:
            d = r["dm_rate"]
            print(f"placebo {f:11s} n={r['n']:,} hits={r['hits']:,} dm {100 * d['real']:.2f}% vs {100 * d['placebo_mean']:.2f}% "
                  f"edge {100 * (d['real'] - d['placebo_mean']):+.2f} pp z={(d['z'] or 0):+.1f}")
        else:
            print(f"placebo {f}: {r}")

    # cases: before / after
    res["cases"] = {}
    for name, ids in CASE_IDS.items():
        lo, hi = CASES[name]["window"]
        s = g.where(F.col("owner_cik").isin(ids["owner_cik"]) & (F.col("issuer_cik") == ids["issuer_cik"]))
        r = s.agg(F.count("*").alias("lots"), F.sum("value").alias("value"),
                  F.max("rule_score_v2").alias("max_rule_v2"), F.max("rule_score").alias("max_rule_5f"),
                  F.max("ml_score").alias("max_ml"), F.sum(F.col("v2").cast("int")).alias("strong_v2"),
                  F.sum(F.col("price").cast("int")).alias("strong_5f"),
                  F.sum(F.col("ar_5").isNotNull().cast("int")).alias("lots_with_ar5"),
                  F.sum(F.col("price_fix").cast("int")).alias("lots_price_fix"),
                  F.max("camp_rule_score").alias("max_camp_rule"), F.max("camp_ml_score").alias("max_camp_ml"),
                  F.sum(F.col("camp").cast("int")).alias("lots_camp_strong"),
                  F.sum(F.col("review").cast("int")).alias("lots_review")).first().asDict()
        cs = (camp.where(F.col("owner_cik").isin(ids["owner_cik"]) & (F.col("issuer_cik") == ids["issuer_cik"]))
              .select("campaign_id", "trans_code", "start_date", "end_date", "n_lots", "total_value", "pct_holdings",
                      "min_plan_age", "plan_share", "rs_event", "rs_proximity", "rs_size", "rs_role", "rs_history",
                      "rs_10b5_1", "rs_young_plan", "camp_rule_score", "camp_ml_score", "camp_strong",
                      "review_young_plan", "materiality_unknown").orderBy("start_date").toPandas())
        r["campaigns"] = cs.to_dict("records")
        res["cases"][name] = r
        print(name, json.dumps(r, default=str, indent=1))
    # timelines for the chart
    ev = (spark.read.parquet(f"{config.HDFS_SILVER}/silver_events").select("cik", "accession_number", "filing_date", "items")
          .join(er, ["cik", "accession_number"], "left"))
    for name in ("peizer", "peterman"):
        ids, (lo, hi) = CASE_IDS[name], CASES[name]["window"]
        if name == "peterman":
            lo = "2023-01-01"
        (g.where((F.col("issuer_cik") == ids["issuer_cik"]) & F.col("trans_date").between(lo, hi))
         .select("owner_cik", "owner_name", "owner_role", "trans_code", "trans_date", "value", "plan", "plan_age_days")
         .toPandas().to_csv(os.path.join(out, f"timeline_{name}_trades.csv"), index=False))
        (ev.where((F.col("cik") == ids["issuer_cik"]) & F.col("filing_date").between(lo, hi))
         .select("filing_date", "items", "ar_5", "material").toPandas()
         .to_csv(os.path.join(out, f"timeline_{name}_8k.csv"), index=False))
    with open(os.path.join(out, "check.json"), "w") as fh:
        json.dump(res, fh, indent=1, default=str)
    spark.stop()


if __name__ == "__main__":
    main()
