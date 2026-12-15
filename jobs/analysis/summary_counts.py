"""Summary counts of flagged trades per company, year, event type and insider role -> gold/summary_counts.

Trades: gold/alerts_v2 (every trade except price/value outliers). Two flags:
  strong          strong_alert (v2: rule_score >= 70 and ml_score >= 95), the flag the dashboard shows
  proposal_flag   the proposal's definition: the linked 8-K is material, the trade is on its side
                  (direction_match) and the insider is opportunistic that year (label)
Event type of the linked 8-K (1-30 trading days later), as in Phase 5c: 2.02 earnings / 1.01 agreement /
5.02 exec change / other, or "no 8-K within 30 days".
One long table, one row per (dim, key): dim in total / company / year / event_type / owner_role / trans_code.
Company = issuer_cik, labelled with its latest ticker and name. Year = year of trans_date as filed, so a few typo
dates (e.g. year 0025, kept as filed in silver_trades) give extra year rows.
Written as Parquet to <gold>/summary_counts (new path) and as CSV to --out.

  IW_RUN=full spark-submit --master yarn --deploy-mode client --driver-memory 1g --executor-memory 4g \
    --num-executors 4 --py-files config.py,jobs/returns.py,jobs/analysis/placebo.py \
    jobs/analysis/summary_counts.py --out ~/iw_eval
"""
import argparse
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import config
from placebo import event_type

DIM_NAMES = ["total", "company", "year", "event_type", "owner_role", "trans_code"]


def dims():
    """dim name -> key column (a function: Spark columns need an active session)."""
    return {
        "total": F.lit("all"),
        "company": F.concat_ws(" · ", F.coalesce("co_ticker", F.lit("?")), "co_name", F.col("issuer_cik").cast("string")),
        "year": F.year("trans_date").cast("string"),
        "event_type": F.when(F.col("days_to_event").isNull(), "no 8-K within 30 days")
                       .otherwise(event_type(F.coalesce("event_items", F.lit("")))),
        "owner_role": F.col("owner_role"),
        "trans_code": F.col("trans_code"),
    }


def company_names(df):
    """Add co_ticker / co_name: the issuer's ticker and name on its latest trade, so a renamed company is one row."""
    names = df.groupBy("issuer_cik").agg(F.max_by("ticker", "trans_date").alias("co_ticker"),
                                         F.max_by("issuer_name", "trans_date").alias("co_name"))
    return df.join(names, "issuer_cik", "left")


def flag_columns(df):
    proposal = (F.coalesce("event_material", F.lit(False)) & F.coalesce("direction_match", F.lit(False))
                & (F.col("label") == "opportunistic"))
    return (df.withColumn("strong", F.coalesce("strong_alert", F.lit(False)))
            .withColumn("proposal_flag", proposal))


def counts(df, dim, key):
    filing = F.concat_ws("|", "owner_cik", "accession_number")
    return (df.groupBy(key.alias("key"))
            .agg(F.count("*").alias("n_trades"), F.countDistinct(filing).alias("n_filings"),
                 F.sum("value").alias("value_usd"),
                 F.sum(F.col("strong").cast("long")).alias("n_strong"),
                 F.countDistinct(F.when(F.col("strong"), filing)).alias("n_strong_filings"),
                 F.sum(F.col("proposal_flag").cast("long")).alias("n_proposal_flag"),
                 F.countDistinct(F.when(F.col("proposal_flag"), filing)).alias("n_proposal_filings"))
            .withColumn("dim", F.lit(dim))
            .withColumn("strong_per_1k", F.round(1000 * F.col("n_strong") / F.col("n_trades"), 3))
            .select("dim", "key", "n_trades", "n_filings", "value_usd", "n_strong", "n_strong_filings",
                    "strong_per_1k", "n_proposal_flag", "n_proposal_filings"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.expanduser("~/iw_eval"))
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    spark = (SparkSession.builder.appName("insiderwatch-summary-counts")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    df = company_names(flag_columns(spark.read.parquet(f"{config.HDFS_GOLD}/alerts_v2"))).cache()
    out = None
    for dim, key in dims().items():
        c = counts(df, dim, key)
        out = c if out is None else out.unionByName(c)
    out = out.orderBy("dim", F.desc("n_strong"), F.desc("n_trades")).coalesce(1).cache()
    out.write.mode("overwrite").parquet(f"{config.HDFS_GOLD}/summary_counts")
    pdf = out.toPandas()
    spark.stop()
    pdf.to_csv(f"{a.out}/summary_counts.csv", index=False)
    for dim in DIM_NAMES:
        d = pdf[pdf.dim == dim]
        print(f"== {dim} ({len(d):,} rows)")
        print(d.head(12).to_string(index=False))


if __name__ == "__main__":
    main()
