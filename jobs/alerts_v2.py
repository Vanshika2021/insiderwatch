"""Phase 5e Step 3: gold/alerts -> gold/alerts_v2 (new path; gold/alerts is not changed).

v2 keeps every v1 column, link, rule part and ml_score, and changes two rule parts:
  1. 10b5-1: plan = checkbox (aff_10b5_1) OR footnote/remarks plan (gold/plan_flags.plan_text).
     young_plan = plan AND plan_age_days < YOUNG_DAYS (gold/plan_age; adoption or latest amendment date).
     rs_10b5_1 = W_10B5_1 (-15) on the checkbox, as in v1, except for a young plan (0): the discount keeps its
     v1 scope, so the footnote flag only feeds plan age and is not a new discount.
     rs_young_plan = --young-weight for a young plan (weight chosen from the Phase 5e Step 2 test).
  2. Materiality fallback: materiality_unknown = a linked 8-K whose materiality is null (no prices for the
     issuer / event, e.g. price_flag = no_close). v1 scored those 0; v2 gives rs_event = the mean rs_event of
     linked trades whose materiality is known (a neutral expected value, computed from the data).
rule_score = clamp(sum of parts, 0, 100); strong_alert = rule_score >= 70 AND ml_score >= 95 (as v1).
v1 values are kept as rule_score_v1, rs_event_v1, rs_10b5_1_v1, strong_alert_v1.

  IW_RUN=full spark-submit --master yarn --deploy-mode client --driver-memory 1g --executor-memory 4g \
    --num-executors 4 --py-files config.py jobs/alerts_v2.py --young-weight 5
"""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import config

STRONG_RULE, STRONG_ML = 70, 95
W_10B5_1 = -15
YOUNG_DAYS = 90
PARTS = ["rs_event", "rs_proximity", "rs_size", "rs_role", "rs_history", "rs_10b5_1", "rs_young_plan"]


def add_plan_columns(a, flags, age):
    """gold/alerts + plan_flags + plan_age -> + plan, young_plan, materiality_unknown."""
    return (a.join(flags, ["accession_number", "trans_sk"], "left").join(age, ["accession_number", "trans_sk"], "left")
            .fillna(False, ["plan_text"])
            .withColumn("plan", F.coalesce("aff_10b5_1", F.lit(False)) | F.col("plan_text"))
            .withColumn("young_plan", F.col("plan") & F.coalesce(F.col("plan_age_days") < YOUNG_DAYS, F.lit(False)))
            .withColumn("materiality_unknown", F.col("days_to_event").isNotNull() & F.col("event_material").isNull()))


def unknown_event_weight(df):
    """Mean v1 rs_event of linked trades whose materiality is known, rounded to 2 decimals."""
    known = df.where(F.col("days_to_event").isNotNull() & F.col("event_material").isNotNull())
    return round(known.agg(F.avg("rs_event")).first()[0], 2)


def rescore_v2(df, w_young, w_unknown):
    """Keep the v1 values as *_v1; recompute rs_event, rs_10b5_1, rs_young_plan, rule_score and strong_alert."""
    df = (df.withColumnRenamed("rule_score", "rule_score_v1").withColumnRenamed("strong_alert", "strong_alert_v1")
          .withColumn("rs_event_v1", F.col("rs_event")).withColumn("rs_10b5_1_v1", F.col("rs_10b5_1"))
          .withColumn("rs_event", F.when(F.col("materiality_unknown"), F.lit(w_unknown)).otherwise(F.col("rs_event")))
          .withColumn("rs_10b5_1", F.when(F.coalesce("aff_10b5_1", F.lit(False)) & ~F.col("young_plan"), W_10B5_1)
                      .otherwise(0))
          .withColumn("rs_young_plan", F.when(F.col("young_plan"), F.lit(w_young)).otherwise(F.lit(0.0))))
    total = sum(F.coalesce(F.col(c).cast("double"), F.lit(0.0)) for c in PARTS)
    return (df.withColumn("rule_score", F.round(F.least(F.lit(100.0), F.greatest(F.lit(0.0), total)), 2))
            .withColumn("strong_alert", F.coalesce((F.col("rule_score") >= STRONG_RULE) & (F.col("ml_score") >= STRONG_ML),
                                                   F.lit(False)))
            .withColumn("young_plan_weight", F.lit(w_young)).withColumn("unknown_event_weight", F.lit(w_unknown)))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--young-weight", type=float, required=True)
    w_young = ap.parse_args().young_weight
    spark = (SparkSession.builder.appName("insiderwatch-alerts-v2")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
             .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    a = spark.read.parquet(f"{config.HDFS_GOLD}/alerts")
    flags = spark.read.parquet(f"{config.HDFS_GOLD}/plan_flags").select("accession_number", "trans_sk", "plan_text")
    age = spark.read.parquet(f"{config.HDFS_GOLD}/plan_age").select("accession_number", "trans_sk", "plan_adopt_date",
                                                                    "plan_date_kind", "plan_age_days")
    df = add_plan_columns(a, flags, age)
    w_unknown = unknown_event_weight(df)
    print(f"neutral rs_event for materiality_unknown = mean rs_event of linked trades with known materiality = {w_unknown}")
    df = rescore_v2(df, w_young, w_unknown)
    df.write.mode("overwrite").partitionBy("quarter").parquet(f"{config.HDFS_GOLD}/alerts_v2")

    v = spark.read.parquet(f"{config.HDFS_GOLD}/alerts_v2").cache()
    print(f"rows: {v.count():,} (v1: {a.count():,})")
    print("plan / young plan / materiality_unknown counts:")
    v.agg(F.sum(F.col("plan").cast("int")).alias("plan"), F.sum(F.col("plan_text").cast("int")).alias("plan_text"),
          F.sum(F.coalesce("aff_10b5_1", F.lit(False)).cast("int")).alias("checkbox"),
          F.sum(F.col("young_plan").cast("int")).alias("young_plan"),
          F.sum(F.col("materiality_unknown").cast("int")).alias("materiality_unknown"),
          F.sum((F.col("materiality_unknown") & (F.col("price_flag") == "no_close")).cast("int")).alias("unknown_no_close")).show()
    print("strong alerts v1 vs v2 (trades):")
    v.groupBy("strong_alert_v1", "strong_alert").count().orderBy("strong_alert_v1", "strong_alert").show()
    fil = (v.groupBy("accession_number").agg(F.max(F.col("strong_alert_v1").cast("int")).alias("s1"),
                                             F.max(F.col("strong_alert").cast("int")).alias("s2")))
    print("strong alerts v1 vs v2 (filings):")
    fil.groupBy("s1", "s2").count().orderBy("s1", "s2").show()
    print("why new strong-alert trades changed (young_plan / materiality_unknown / plan discount added):")
    (v.where("strong_alert AND NOT strong_alert_v1")
     .groupBy("young_plan", "materiality_unknown", F.col("rs_10b5_1_v1").alias("v1_10b5_1"), "rs_10b5_1").count().show())
    print("why removed (v1 strong, v2 not):")
    (v.where("strong_alert_v1 AND NOT strong_alert")
     .groupBy("young_plan", "materiality_unknown", F.col("rs_10b5_1_v1").alias("v1_10b5_1"), "rs_10b5_1", "plan_text").count().show())
    print("top 10 new strong-alert filings:")
    (v.join(fil.where("s2 = 1 AND s1 = 0").select("accession_number"), "accession_number")
     .groupBy("accession_number", "ticker", "issuer_name", "owner_name", "owner_role", "trans_code")
     .agg(F.min("trans_date").alias("first_date"), F.count("*").alias("lots"), F.round(F.sum("value")).alias("value"),
          F.max("rule_score_v1").alias("rule_v1"), F.max("rule_score").alias("rule_v2"), F.round(F.max("ml_score"), 1).alias("ml"),
          F.max(F.col("young_plan").cast("int")).alias("young"), F.min("plan_age_days").alias("plan_age"),
          F.max(F.col("materiality_unknown").cast("int")).alias("mat_unknown"),
          F.max(F.col("event_material").cast("int")).alias("material"), F.max(F.col("direction_match").cast("int")).alias("dm"))
     .orderBy(F.desc("rule_v2"), F.desc("ml"), F.desc("value")).show(10, truncate=28))
    spark.stop()


if __name__ == "__main__":
    main()
