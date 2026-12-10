"""Phase 5f Steps 2-3: campaign scoring and the review_young_plan flag, from gold/alerts_5f.

Campaign: one insider's same-direction trades (P or S) at one issuer, in trans_date order; a gap of GAP_DAYS or more
calendar days starts a new campaign. Every trade in alerts_5f belongs to exactly one campaign.

Campaign rule score (same parts and weights as alerts_v2, applied to the campaign):
  rs_event + rs_proximity  from the lot with the highest rs_event + rs_proximity (its linked 8-K)
  rs_size      15 * clip(log2(total_value / insider's median campaign total, campaigns started earlier) / 4, 0, 1);
               0 with no earlier campaign
  rs_role      highest lot rs_role; rs_history: the first lot's rs_history
  rs_10b5_1    -15 if any lot has the checkbox and no lot is a young plan; rs_young_plan +5 if any lot is a young plan
  camp_rule_score = clamp(sum, 0, 100)
Campaign ML score: Isolation Forest (jobs/alerts.py settings) on campaign features, campaigns >= $10k only, as a
percentile 0-100. camp_strong = camp_rule_score >= 70 AND camp_ml_score >= 95.
review_young_plan (separate from strong alerts): some plan lot traded <= YOUNG_REVIEW_DAYS after its plan's adoption
(or amendment) date AND total_value > the 95th percentile of campaign totals.

Outputs (new paths): gold/campaign_alerts (one row per campaign), gold/campaign_lots (trade -> campaign_id).

  IW_RUN=full PYTHONPATH=~/iw_pylibs spark-submit --master yarn --deploy-mode client --driver-memory 1g \
    --executor-memory 4g --num-executors 4 --archives ~/iw_pylibs.zip#pylibs --conf spark.executorEnv.PYTHONPATH=pylibs \
    --py-files config.py jobs/analysis/phase5f_campaigns.py --out ~/iw_phase5f
"""
import argparse
import json
import os
import pickle

import numpy as np
import pandas as pd
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType
from sklearn.ensemble import IsolationForest

import config

GAP_DAYS = 30
YOUNG_REVIEW_DAYS = 30
REVIEW_PCT = 0.95
ML_MIN_VALUE, ML_SAMPLE, SEED = 10_000, 100_000, 42
STRONG_RULE, STRONG_ML = 70, 95
W_SIZE, SIZE_FULL_LOG2, W_10B5_1 = 15, 4, -15
FEATURES = ["log_total_value", "log_n_lots", "log_days_span", "pct_holdings_f", "has_pct", "log_size_vs_median",
            "days_to_event_f", "event_abs_ar_5", "material_f", "direction_match_f", "is_officer_f", "is_director_f",
            "is_ten_pct_f", "is_purchase", "is_opportunistic", "is_routine", "plan_f", "young_plan_f", "checkbox_f"]


def campaigns(a, st):
    key = ["owner_cik", "issuer_cik", "trans_code"]
    w = Window.partitionBy(*key).orderBy("trans_date", "trans_sk")
    lots = (a.join(st, ["accession_number", "trans_sk"], "left")
            .withColumn("gap", F.datediff("trans_date", F.lag("trans_date").over(w)))
            .withColumn("new", F.when(F.col("gap").isNull() | (F.col("gap") >= GAP_DAYS), 1).otherwise(0))
            .withColumn("seq", F.sum("new").over(w.rowsBetween(Window.unboundedPreceding, 0)))
            .withColumn("campaign_id", F.concat_ws("_", "owner_cik", "issuer_cik", "trans_code", "seq")))
    order = F.struct("trans_date", "trans_sk")
    best = F.struct((F.coalesce("rs_event", F.lit(0.0)) + F.coalesce("rs_proximity", F.lit(0.0))).alias("k"),
                    "rs_event", "rs_proximity", "days_to_event", "event_filing_date", "event_items", "event_ar_5",
                    "event_material", "direction_match", "materiality_unknown")
    plan_age = F.when(F.col("plan"), F.col("plan_age_days"))
    c = (lots.groupBy("campaign_id", *key)
         .agg(F.min("trans_date").alias("start_date"), F.max("trans_date").alias("end_date"),
              F.count("*").alias("n_lots"), F.countDistinct("trans_date").alias("n_days"),
              F.countDistinct("accession_number").alias("n_filings"),
              F.sum("value").alias("total_value"), F.sum("shares").alias("total_shares"),
              F.max_by("shares_owned_after", order).alias("owned_after_last"),
              F.first("owner_name").alias("owner_name"), F.first("issuer_name").alias("issuer_name"),
              F.first("ticker").alias("ticker"), F.max("rs_role").alias("rs_role"),
              F.min_by("owner_role", order).alias("owner_role"), F.min_by("label", order).alias("label"),
              F.min_by("rs_history", order).alias("rs_history"),
              F.max(F.col("plan").cast("int")).alias("plan_any"),
              F.avg(F.col("plan").cast("double")).alias("plan_share"),
              F.max(F.col("young_plan").cast("int")).alias("young_any"),
              F.max(F.coalesce("aff_10b5_1", F.lit(False)).cast("int")).alias("checkbox_any"),
              F.min(plan_age).alias("min_plan_age"), F.min_by("plan_age_days", order).alias("first_lot_plan_age"),
              F.max(best).alias("best"), F.max("rule_score").alias("max_lot_rule"), F.max("ml_score").alias("max_lot_ml"),
              F.max(F.col("strong_alert").cast("int")).alias("any_lot_strong"),
              F.max(F.col("price_fix").cast("int")).alias("any_price_fix"))
         .select("*", *[F.col(f"best.{x}").alias(x) for x in ["rs_event", "rs_proximity", "days_to_event", "event_filing_date",
                                                              "event_items", "event_ar_5", "event_material",
                                                              "direction_match", "materiality_unknown"]]).drop("best"))
    sh, own = F.col("total_shares"), F.col("owned_after_last")
    pct = F.when(F.col("trans_code") == "S", sh / (sh + own)).otherwise(sh / own)
    c = (c.withColumn("days_span", F.datediff("end_date", "start_date"))
         .withColumn("pct_holdings", F.when((own.isNotNull()) & (own >= 0) & (sh > 0),
                                            F.least(F.lit(1.0), F.greatest(F.lit(0.0), pct))))
         .withColumn("year", F.year("start_date")))
    hist = Window.partitionBy("owner_cik").orderBy(F.datediff("start_date", F.lit("1970-01-01"))) \
                 .rangeBetween(Window.unboundedPreceding, -1)
    c = (c.withColumn("prior_median_total", F.percentile_approx("total_value", 0.5, 10000).over(hist))
         .withColumn("size_vs_median", F.when(F.col("prior_median_total") > 0,
                                              F.col("total_value") / F.col("prior_median_total"))))
    return lots.select("accession_number", "trans_sk", "campaign_id"), c


def rule(c, w_young):
    c = (c.withColumn("rs_size", F.coalesce(W_SIZE * F.least(F.lit(1.0), F.greatest(F.lit(0.0),
                      F.log2(F.col("size_vs_median")) / SIZE_FULL_LOG2)), F.lit(0.0)))
         .withColumn("rs_10b5_1", F.when((F.col("checkbox_any") == 1) & (F.col("young_any") == 0), W_10B5_1).otherwise(0))
         .withColumn("rs_young_plan", F.when(F.col("young_any") == 1, F.lit(w_young)).otherwise(F.lit(0.0))))
    parts = ["rs_event", "rs_proximity", "rs_size", "rs_role", "rs_history", "rs_10b5_1", "rs_young_plan"]
    total = sum(F.coalesce(F.col(p).cast("double"), F.lit(0.0)) for p in parts)
    return c.withColumn("camp_rule_score", F.round(F.least(F.lit(100.0), F.greatest(F.lit(0.0), total)), 2))


def features(c):
    b = lambda x: F.coalesce(F.col(x).cast("double"), F.lit(0.0))
    eq = lambda x, v: (F.col(x) == v).cast("double")
    return (c.withColumn("log_total_value", F.log10(F.col("total_value") + 1))
            .withColumn("log_n_lots", F.log1p(F.col("n_lots").cast("double")))
            .withColumn("log_days_span", F.log1p(F.col("days_span").cast("double")))
            .withColumn("pct_holdings_f", b("pct_holdings")).withColumn("has_pct", F.col("pct_holdings").isNotNull().cast("double"))
            .withColumn("log_size_vs_median", F.log2(F.greatest(F.lit(1.0), F.coalesce("size_vs_median", F.lit(1.0)))))
            .withColumn("days_to_event_f", F.coalesce(F.col("days_to_event").cast("double"), F.lit(31.0)))
            .withColumn("event_abs_ar_5", F.coalesce(F.abs("event_ar_5"), F.lit(0.0)))
            .withColumn("material_f", b("event_material")).withColumn("direction_match_f", b("direction_match"))
            .withColumn("is_officer_f", eq("owner_role", "officer")).withColumn("is_director_f", eq("owner_role", "director"))
            .withColumn("is_ten_pct_f", eq("owner_role", "10% owner")).withColumn("is_purchase", eq("trans_code", "P"))
            .withColumn("is_opportunistic", eq("label", "opportunistic")).withColumn("is_routine", eq("label", "routine"))
            .withColumn("plan_f", b("plan_any")).withColumn("young_plan_f", b("young_any"))
            .withColumn("checkbox_f", b("checkbox_any")))


def ml(spark, c):
    c = c.withColumn("ml_eligible", F.col("total_value") >= ML_MIN_VALUE)
    elig = c.where("ml_eligible")
    n = elig.count()
    sample = elig.select(*FEATURES).sample(False, min(1.0, 1.3 * ML_SAMPLE / n), SEED).limit(ML_SAMPLE).toPandas()
    model = IsolationForest(n_estimators=200, max_samples=256, random_state=SEED, n_jobs=1).fit(sample[FEATURES].values)
    print(f"campaign isolation forest: {len(sample):,} of {n:,} eligible campaigns")
    bc = spark.sparkContext.broadcast(pickle.dumps(model))

    @F.pandas_udf(DoubleType())
    def anomaly(feats: pd.DataFrame) -> pd.Series:
        m = pickle.loads(bc.value)
        return pd.Series(-m.score_samples(feats[FEATURES].to_numpy(dtype=np.float64)))

    c = c.withColumn("camp_ml_anomaly", F.when(F.col("ml_eligible"), anomaly(F.struct(*FEATURES))))
    rank = F.percent_rank().over(Window.partitionBy("ml_eligible").orderBy("camp_ml_anomaly"))
    return c.withColumn("camp_ml_score", F.when(F.col("ml_eligible"), F.round(100 * rank, 2))).drop("ml_eligible"), n


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)
    spark = (SparkSession.builder.appName("insiderwatch-phase5f-campaigns")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
             .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    G = config.HDFS_GOLD
    a = spark.read.parquet(f"{G}/alerts_5f")
    w_young = a.select("young_plan_weight").first()[0]
    st = spark.read.parquet(f"{config.HDFS_SILVER}/silver_trades").select("accession_number", "trans_sk", "shares_owned_after")
    lots, c = campaigns(a, st)
    c = features(rule(c, w_young)).cache()
    c, n_elig = ml(spark, c)
    p95 = c.agg(F.percentile_approx("total_value", REVIEW_PCT, 10000)).first()[0]
    c = (c.withColumn("camp_strong", F.coalesce((F.col("camp_rule_score") >= STRONG_RULE)
                                                & (F.col("camp_ml_score") >= STRONG_ML), F.lit(False)))
         .withColumn("review_young_plan", F.coalesce((F.col("min_plan_age") <= YOUNG_REVIEW_DAYS)
                                                     & (F.col("total_value") > p95), F.lit(False)))
         .withColumn("review_value_cutoff", F.lit(p95)).drop(*[f for f in FEATURES if f not in ("pct_holdings_f",)]))
    c.write.mode("overwrite").partitionBy("year").parquet(f"{G}/campaign_alerts")
    lots.write.mode("overwrite").parquet(f"{G}/campaign_lots")
    c = spark.read.parquet(f"{G}/campaign_alerts").cache()
    res = {"campaigns": c.count(), "ml_eligible": n_elig, "review_value_cutoff_p95": p95,
           "camp_strong": c.where("camp_strong").count(), "review_young_plan": c.where("review_young_plan").count(),
           "lots_per_campaign_median": c.agg(F.percentile_approx("n_lots", 0.5)).first()[0],
           "camp_rule_ge70": c.where(F.col("camp_rule_score") >= 70).count()}
    print(json.dumps(res, indent=1))
    c.select("n_lots", "total_value", "days_span", "pct_holdings", "camp_rule_score", "camp_ml_score").summary().show()
    with open(os.path.join(args.out, "campaigns.json"), "w") as fh:
        json.dump(res, fh, indent=1, default=str)
    spark.stop()


if __name__ == "__main__":
    main()
