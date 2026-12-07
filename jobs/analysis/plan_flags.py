"""Phase 5d: a 10b5-1 plan flag from Form 4 text, consistent before and after the 2023 checkbox.

The AFF10B5ONE checkbox (aff_10b5_1) exists only for filings from 2023-04-01. Before that, plan trades
were disclosed in footnotes ("effected pursuant to a Rule 10b5-1 trading plan") or in the Remarks.
For every silver_trades trade (accession_number, trans_sk):
  fn_plan      a footnote referenced by this trade's *_FN columns mentions 10b5-1 without a negation
  fn_not       a referenced footnote mentions 10b5-1 with a negation ("not ... pursuant to ... 10b5-1")
  remarks_plan the filing's REMARKS mention 10b5-1 without a negation
  plan_text    fn_plan or remarks_plan
Writes gold/plan_flags (new path) and prints agreement with the checkbox where it exists.

  IW_RUN=full spark-submit --master yarn --deploy-mode client --driver-memory 1g --executor-memory 4g \
    --num-executors 4 --py-files config.py,jobs/ingest_clean.py,jobs/tickers.py jobs/analysis/plan_flags.py
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import config
from ingest_clean import read_tsv

PLAN = r"(?i)10\s?b\s?-?\s?5\s?[-‐‑–—]?\s?1(?![0-9])"
NEG = r"(?i)\bnot\b[^.;]{0,80}10\s?b\s?-?\s?5|\bother than\b[^.;]{0,40}10\s?b\s?-?\s?5"


def mention(c):
    return c.rlike(PLAN) & ~c.rlike(NEG), c.rlike(PLAN) & c.rlike(NEG)


def plan_texts(spark, quarters):
    """(accession_number, trans_sk, source, text) for every plan mention without a negation: footnotes
    referenced by the trade's *_FN columns, and the filing's REMARKS (for every trade in the filing)."""
    fn = read_tsv(spark, quarters, "FOOTNOTES")
    aff, _ = mention(F.coalesce("FOOTNOTE_TXT", F.lit("")))
    fn = fn.where(aff).select(F.col("ACCESSION_NUMBER").alias("accession_number"),
                              F.trim("FOOTNOTE_ID").alias("fid"), F.col("FOOTNOTE_TXT").alias("text"))
    tr = read_tsv(spark, quarters, "NONDERIV_TRANS")
    fn_cols = [c for c in tr.columns if c.endswith("_FN")]
    refs = (tr.select(F.col("ACCESSION_NUMBER").alias("accession_number"),
                      F.col("NONDERIV_TRANS_SK").cast("long").alias("trans_sk"),
                      F.explode(F.split(F.concat_ws(",", *fn_cols), r"[,\s]+")).alias("fid"))
            .where(F.col("fid") != "").distinct())
    from_fn = refs.join(fn, ["accession_number", "fid"]).select("accession_number", "trans_sk", F.lit("footnote").alias("source"), "text")
    sub = read_tsv(spark, quarters, "SUBMISSION")
    r_aff, _ = mention(F.coalesce("REMARKS", F.lit("")))
    rem = sub.where(r_aff).select(F.col("ACCESSION_NUMBER").alias("accession_number"), F.col("REMARKS").alias("text"))
    from_rem = (tr.select(F.col("ACCESSION_NUMBER").alias("accession_number"), F.col("NONDERIV_TRANS_SK").cast("long").alias("trans_sk"))
                .join(rem, "accession_number").select("accession_number", "trans_sk", F.lit("remarks").alias("source"), "text"))
    return from_fn.unionByName(from_rem).distinct()


def main():
    spark = (SparkSession.builder.appName("insiderwatch-phase5d-plan-flags")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
             .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    quarters = [f"{y}q{q}" for y in range(config.START_YEAR, config.END_YEAR + 1) for q in range(1, 5)]

    fn = read_tsv(spark, quarters, "FOOTNOTES")
    aff, neg = mention(F.coalesce("FOOTNOTE_TXT", F.lit("")))
    fn = (fn.select(F.col("ACCESSION_NUMBER").alias("accession_number"), F.trim("FOOTNOTE_ID").alias("fid"),
                    aff.alias("aff"), neg.alias("neg"))
          .where("aff OR neg").distinct())

    tr = read_tsv(spark, quarters, "NONDERIV_TRANS")
    fn_cols = [c for c in tr.columns if c.endswith("_FN")]
    refs = (tr.select(F.col("ACCESSION_NUMBER").alias("accession_number"),
                      F.col("NONDERIV_TRANS_SK").cast("long").alias("trans_sk"),
                      F.explode(F.split(F.concat_ws(",", *fn_cols), r"[,\s]+")).alias("fid"))
            .where(F.col("fid") != "").distinct())
    per_trade = (refs.join(fn, ["accession_number", "fid"])
                 .groupBy("accession_number", "trans_sk")
                 .agg(F.max(F.col("aff").cast("int")).alias("fn_plan"), F.max(F.col("neg").cast("int")).alias("fn_not")))

    sub = read_tsv(spark, quarters, "SUBMISSION")
    r_aff, _ = mention(F.coalesce("REMARKS", F.lit("")))
    remarks = (sub.select(F.col("ACCESSION_NUMBER").alias("accession_number"), r_aff.cast("int").alias("remarks_plan"))
               .groupBy("accession_number").agg(F.max("remarks_plan").alias("remarks_plan")))

    t = spark.read.parquet(f"{config.HDFS_SILVER}/silver_trades").select(
        "accession_number", "trans_sk", "trans_code", "trans_date", "aff_10b5_1")
    out = (t.join(per_trade, ["accession_number", "trans_sk"], "left")
           .join(remarks, "accession_number", "left")
           .fillna(0, ["fn_plan", "fn_not", "remarks_plan"])
           .withColumn("fn_plan", F.col("fn_plan") == 1).withColumn("fn_not", F.col("fn_not") == 1)
           .withColumn("remarks_plan", F.col("remarks_plan") == 1)
           .withColumn("plan_text", F.col("fn_plan") | F.col("remarks_plan")))
    out.write.mode("overwrite").parquet(f"{config.HDFS_GOLD}/plan_flags")

    out = spark.read.parquet(f"{config.HDFS_GOLD}/plan_flags")
    print("rows:", out.count())
    print("share flagged by year and code (plan_text, fn_plan, remarks_plan, fn_not, checkbox true):")
    (out.groupBy(F.year("trans_date").alias("year"), "trans_code")
     .agg(F.count("*").alias("n"), F.round(F.avg(F.col("plan_text").cast("int")), 4).alias("plan_text"),
          F.round(F.avg(F.col("fn_plan").cast("int")), 4).alias("fn_plan"),
          F.round(F.avg(F.col("remarks_plan").cast("int")), 4).alias("remarks_plan"),
          F.round(F.avg(F.col("fn_not").cast("int")), 4).alias("fn_not"),
          F.round(F.avg(F.col("aff_10b5_1").cast("int")), 4).alias("checkbox"))
     .where("year BETWEEN 2015 AND 2025").orderBy("year", "trans_code").show(30))
    print("agreement with the checkbox, trades dated 2023-04-01 or later with the checkbox present:")
    (out.where((F.col("trans_date") >= "2023-04-01") & F.col("aff_10b5_1").isNotNull())
     .groupBy("aff_10b5_1", "plan_text").count().orderBy("aff_10b5_1", "plan_text").show())
    spark.stop()


if __name__ == "__main__":
    main()
