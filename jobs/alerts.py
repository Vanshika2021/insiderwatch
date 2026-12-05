"""gold/trade_returns + silver_events + event_returns + routine labels -> gold/alerts.

One row per trade in trade_returns (price_outlier / value_outlier already excluded) with:
  - the linked 8-K: same issuer CIK, filed 1..30 trading days after trans_date; the nearest
    material one if any, else the nearest (events without prices link with null ar_5 / material)
  - direction_match: (P and event_ar_5 > 0) or (S and event_ar_5 < 0)
  - routine label on (owner_cik, year(trans_date)), missing -> insufficient_history
  - ar_* winsorized at the 1st / 99th percentile
  - rule_score (0-100, weights below and in SCHEMA.md) and ml_score (Isolation Forest, trades of
    at least ML_MIN_VALUE only); strong_alert when both are high
Also writes gold/alerts_by_filing: one row per (owner_cik, issuer_cik, accession_number).

Needs scikit-learn / pandas / pyarrow (not installed on the cluster): build ~/iw_pylibs.zip
(see README) and run on YARN:
  PYTHONPATH=~/iw_pylibs spark-submit --master yarn --deploy-mode client --driver-memory 1g \
    --executor-memory 4g --num-executors 4 --archives ~/iw_pylibs.zip#pylibs \
    --conf spark.executorEnv.PYTHONPATH=pylibs --py-files config.py,jobs/returns.py jobs/alerts.py
"""
import pickle

import numpy as np
import pandas as pd
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType
from sklearn.ensemble import IsolationForest

import config
from returns import EXCLUDED_FLAGS, calendar

LINK_DAYS = 30
WINSOR = (0.01, 0.99)
ML_SAMPLE = 100_000
ML_MIN_VALUE = 10_000   # smaller trades are not trained on or scored (ml_score null)
SEED = 42
STRONG_RULE, STRONG_ML = 70, 95

# rule_score weights (also in SCHEMA.md). Positive parts sum to 100; the total is clamped to 0..100.
W_MATERIAL_MATCH = 40   # linked event is material and moves in the trade's direction
W_MATERIAL_ONLY = 10    # material but the opposite direction
W_PROXIMITY = 15        # * (LINK_DAYS + 1 - days_to_event) / LINK_DAYS
W_SIZE = 15             # * clip(log2(value / insider median) / SIZE_FULL_LOG2, 0, 1)
SIZE_FULL_LOG2 = 4      # 16x the insider's median trade gets full points
W_ROLE = {"officer": 15, "director": 10, "10% owner": 5}
W_HISTORY = {"opportunistic": 15, "insufficient_history": 0, "routine": -10}
W_10B5_1 = -15

FEATURES = ["log_value", "log_value_vs_median", "days_to_event_f", "event_abs_ar_5", "material_f",
            "direction_match_f", "is_officer_f", "is_director_f", "is_ten_pct_f", "is_purchase",
            "is_opportunistic", "is_routine", "aff_10b5_1_f"]


def link_events(spark, tr, day0):
    ev = (spark.read.parquet(f"{config.HDFS_SILVER}/silver_events")
          .select("cik", "accession_number", "form", "filing_date", "items")
          .join(spark.read.parquet(f"{config.HDFS_GOLD}/event_returns")
                .select("cik", "accession_number", "ar_5", "material"), ["cik", "accession_number"], "left")
          .join(day0.withColumnRenamed("event_date", "filing_date"), "filing_date")
          .where(F.col("d0").isNotNull())
          .select(F.col("cik").alias("issuer_cik"), F.col("d0").alias("e_d0"),
                  F.col("accession_number").alias("event_accession"), F.col("form").alias("event_form"),
                  F.col("filing_date").alias("event_filing_date"), F.col("items").alias("event_items"),
                  F.col("ar_5").alias("event_ar_5"), F.col("material").alias("event_material")))
    # Each trade -> its LINK_DAYS candidate event days, then an equi-join on (issuer_cik, day index).
    keys = (tr.select("accession_number", "trans_sk", "issuer_cik", "t_d0").where(F.col("t_d0").isNotNull())
            .withColumn("days_to_event", F.explode(F.sequence(F.lit(1), F.lit(LINK_DAYS))))
            .withColumn("e_d0", F.col("t_d0") + F.col("days_to_event")))
    w = Window.partitionBy("accession_number", "trans_sk").orderBy(
        F.desc(F.coalesce("event_material", F.lit(False))), "days_to_event", "event_accession")
    return (keys.join(ev, ["issuer_cik", "e_d0"])
            .withColumn("rn", F.row_number().over(w)).where("rn = 1")
            .drop("rn", "issuer_cik", "e_d0", "t_d0"))


def winsorize(df, cols):
    qs = {c: df.approxQuantile(c, list(WINSOR), 0.0001) for c in cols}
    for c, (lo, hi) in qs.items():
        df = df.withColumn(c, F.when(F.col(c).isNull(), None).otherwise(F.least(F.greatest(F.col(c), F.lit(lo)), F.lit(hi))))
    return df, qs


def add_rule_score(df):
    material = F.coalesce("event_material", F.lit(False))
    df = (df.withColumn("rs_event", F.when(material & F.col("direction_match"), W_MATERIAL_MATCH)
                        .when(material, W_MATERIAL_ONLY).otherwise(0))
          .withColumn("rs_proximity", F.when(F.col("days_to_event").isNotNull(),
                      W_PROXIMITY * (LINK_DAYS + 1 - F.col("days_to_event")) / LINK_DAYS).otherwise(0.0))
          .withColumn("rs_size", F.coalesce(W_SIZE * F.least(F.lit(1.0), F.greatest(F.lit(0.0),
                      F.log2(F.col("value_vs_median")) / SIZE_FULL_LOG2)), F.lit(0.0)))  # no history: neutral
          .withColumn("rs_role", F.coalesce(F.element_at(F.create_map(*[x for k, v in W_ROLE.items() for x in (F.lit(k), F.lit(v))]),
                                                          F.col("owner_role")), F.lit(0)))
          .withColumn("rs_history", F.element_at(F.create_map(*[x for k, v in W_HISTORY.items() for x in (F.lit(k), F.lit(v))]),
                                                 F.col("label")))
          .withColumn("rs_10b5_1", F.when(F.col("aff_10b5_1"), W_10B5_1).otherwise(0)))
    total = sum(F.coalesce(F.col(c).cast("double"), F.lit(0.0))
                for c in ["rs_event", "rs_proximity", "rs_size", "rs_role", "rs_history", "rs_10b5_1"])
    return df.withColumn("rule_score", F.round(F.least(F.lit(100.0), F.greatest(F.lit(0.0), total)), 2))


def add_features(df):
    b = lambda c: F.coalesce(F.col(c).cast("double"), F.lit(0.0))
    return (df.withColumn("log_value", F.log10(F.col("value") + 1))
            # one-sided: only above the insider's usual size counts; no prior history = neutral (0)
            .withColumn("log_value_vs_median", F.log2(F.greatest(F.lit(1.0), F.coalesce("value_vs_median", F.lit(1.0)))))
            .withColumn("days_to_event_f", F.coalesce(F.col("days_to_event").cast("double"), F.lit(LINK_DAYS + 1.0)))
            .withColumn("event_abs_ar_5", F.coalesce(F.abs("event_ar_5"), F.lit(0.0)))
            .withColumn("material_f", b("event_material")).withColumn("direction_match_f", b("direction_match"))
            .withColumn("is_officer_f", (F.col("owner_role") == "officer").cast("double"))
            .withColumn("is_director_f", (F.col("owner_role") == "director").cast("double"))
            .withColumn("is_ten_pct_f", (F.col("owner_role") == "10% owner").cast("double"))
            .withColumn("is_purchase", (F.col("trans_code") == "P").cast("double"))
            .withColumn("is_opportunistic", (F.col("label") == "opportunistic").cast("double"))
            .withColumn("is_routine", (F.col("label") == "routine").cast("double"))
            .withColumn("aff_10b5_1_f", b("aff_10b5_1")))


def add_ml_score(spark, df):
    df = df.withColumn("ml_eligible", F.col("value") >= ML_MIN_VALUE)
    elig = df.where("ml_eligible")
    n = elig.count()
    print(f"ml eligible (value >= {ML_MIN_VALUE:,}): {n:,} of {df.count():,}")
    sample = elig.select(*FEATURES).sample(False, min(1.0, 1.3 * ML_SAMPLE / n), SEED).limit(ML_SAMPLE).toPandas()
    model = IsolationForest(n_estimators=200, max_samples=256, random_state=SEED, n_jobs=1).fit(sample[FEATURES].values)
    print(f"isolation forest fit on {len(sample):,} rows, {len(FEATURES)} features")
    bc = spark.sparkContext.broadcast(pickle.dumps(model))

    @F.pandas_udf(DoubleType())
    def anomaly(feats: pd.DataFrame) -> pd.Series:
        m = pickle.loads(bc.value)
        return pd.Series(-m.score_samples(feats[FEATURES].to_numpy(dtype=np.float64)))

    df = df.withColumn("ml_anomaly", F.when(F.col("ml_eligible"), anomaly(F.struct(*FEATURES))))
    rank = F.percent_rank().over(Window.partitionBy("ml_eligible").orderBy("ml_anomaly"))
    return df.withColumn("ml_score", F.when(F.col("ml_eligible"), F.round(100 * rank, 2))).drop("ml_eligible")


def by_filing(a):
    """One row per Form 4 filing per insider: lots summed, best scores, and the linked 8-K of the
    highest rule_score lot."""
    ev = F.struct("rule_score", "event_accession", "event_form", "event_filing_date", "event_items",
                  "event_ar_5", "event_material", "days_to_event", "direction_match")
    return (a.groupBy("owner_cik", "issuer_cik", "accession_number")
            .agg(F.first("owner_name").alias("owner_name"), F.first("owner_role").alias("owner_role"),
                 F.first("issuer_name").alias("issuer_name"), F.first("ticker").alias("ticker"),
                 F.concat_ws(",", F.sort_array(F.collect_set("trans_code"))).alias("trans_codes"),
                 F.min("trans_date").alias("first_trans_date"), F.max("trans_date").alias("last_trans_date"),
                 F.count("*").alias("n_trades"), F.sum("shares").alias("total_shares"),
                 F.sum("value").alias("total_value"), F.first("label").alias("label"),
                 F.max(F.coalesce(F.col("aff_10b5_1").cast("int"), F.lit(0))).cast("boolean").alias("any_aff_10b5_1"),
                 F.max("rule_score").alias("max_rule_score"), F.max("ml_score").alias("max_ml_score"),
                 F.max(F.col("strong_alert").cast("int")).cast("boolean").alias("strong_alert"),
                 F.max(ev).alias("ev"), F.first("quarter").alias("quarter"))
            .select("*", "ev.*").drop("ev", "rule_score"))


def main():
    spark = (SparkSession.builder.appName("insiderwatch-alerts")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
             .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    _, day0, _, _ = calendar(spark)

    tr = (spark.read.parquet(f"{config.HDFS_GOLD}/trade_returns").where(~F.col("price_flag").isin(EXCLUDED_FLAGS))
          .join(day0.withColumnRenamed("event_date", "trans_date").withColumnRenamed("d0", "t_d0"), "trans_date", "left"))

    # 1-2. nearest (material first) 8-K 1..30 trading days after the trade, and direction match
    df = tr.join(link_events(spark, tr, day0), ["accession_number", "trans_sk"], "left")

    # 3. routine label
    labels = (spark.read.option("sep", "\t").csv(config.HDFS_ROUTINE).toDF("owner_cik", "year", "label", "months")
              .select(F.col("owner_cik").cast("long"), F.col("year").cast("int"), "label"))
    df = (df.withColumn("year", F.year("trans_date")).join(labels, ["owner_cik", "year"], "left")
          .fillna("insufficient_history", ["label"]).drop("year")).cache()

    # 4. winsorize every ar_* (direction_match uses the sign, which winsorizing does not change)
    df, qs = winsorize(df, ["ar_5", "ar_20", "ar_60", "event_ar_5"])
    for c, (lo, hi) in qs.items():
        print(f"winsorize {c}: [{lo:.4f}, {hi:.4f}]")
    df = df.withColumn("direction_match",
                       ((F.col("trans_code") == "P") & (F.col("event_ar_5") > 0))
                       | ((F.col("trans_code") == "S") & (F.col("event_ar_5") < 0)))
    df = df.withColumn("direction_match", F.coalesce("direction_match", F.lit(False)))

    # 5. rule score; size is relative to the insider's median trade value, point-in-time: only that
    # insider's trades on earlier dates (strictly before trans_date). No history -> null (neutral).
    hist = Window.partitionBy("owner_cik").orderBy(F.datediff("trans_date", F.lit("1970-01-01"))) \
                 .rangeBetween(Window.unboundedPreceding, -1)
    df = (df.withColumn("insider_median_value", F.percentile_approx("value", 0.5, 10000).over(hist))
          .withColumn("value_vs_median", F.when(F.col("insider_median_value") > 0,
                                                F.col("value") / F.col("insider_median_value"))))
    df = add_rule_score(df)

    # 6. ml score
    df = add_features(df).cache()
    df = add_ml_score(spark, df)
    df = df.withColumn("strong_alert", F.coalesce((F.col("rule_score") >= STRONG_RULE) & (F.col("ml_score") >= STRONG_ML),
                                                  F.lit(False)))

    out = df.select(
        "accession_number", "trans_sk", "ticker", "issuer_cik", "issuer_name", "owner_cik", "owner_name",
        "owner_role", "trans_code", "trans_date", "day0_date", "shares", "price", "value", "insider_median_value",
        "value_vs_median", "price_flag", "aff_10b5_1", "label", "ar_5", "ar_20", "ar_60",
        "days_to_event", "event_accession", "event_form", "event_filing_date", "event_items", "event_ar_5",
        "event_material", "direction_match", "rs_event", "rs_proximity", "rs_size", "rs_role", "rs_history",
        "rs_10b5_1", "rule_score", "ml_anomaly", "ml_score", "strong_alert", "quarter")
    out.write.mode("overwrite").partitionBy("quarter").parquet(f"{config.HDFS_GOLD}/alerts")
    a = spark.read.parquet(f"{config.HDFS_GOLD}/alerts")
    print(f"\n===== alerts written: {a.count():,} rows")
    by_filing(a).write.mode("overwrite").partitionBy("quarter").parquet(f"{config.HDFS_GOLD}/alerts_by_filing")
    print(f"===== alerts_by_filing written: {spark.read.parquet(f'{config.HDFS_GOLD}/alerts_by_filing').count():,} rows")
    spark.stop()


if __name__ == "__main__":
    main()
