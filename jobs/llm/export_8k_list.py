"""Phase 10, step 1: export the 8-K list (one row per 8-K) as CSV for sampling.

Reads silver_events and gold/event_returns (read only) and writes one CSV with a header to a NEW folder, by default
iw_llm/8k_list in your own HDFS home (a relative path), so no shared table is touched. Columns:
cik, company, ticker, form, filing_date, accession_number, items, has_prices, ar_5, material, year.

  IW_RUN=full spark-submit --master yarn --deploy-mode client --driver-memory 1g --py-files config.py \
    jobs/llm/export_8k_list.py
  hdfs dfs -getmerge iw_llm/8k_list ~/iw_llm/8k_list.csv
"""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import config


def build(spark, silver, gold):
    ev = spark.read.parquet(f"{silver}/silver_events")
    er = (spark.read.parquet(f"{gold}/event_returns")
          .select("cik", "accession_number", "ar_5", "material").dropDuplicates(["cik", "accession_number"]))
    return (ev.join(er, ["cik", "accession_number"], "left")
            .select("cik", "company", "ticker", "form", F.col("filing_date").cast("string").alias("filing_date"),
                    "accession_number", "items", "has_prices", "ar_5", "material", "year"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="iw_llm/8k_list", help="HDFS folder (relative = your HDFS home)")
    a = ap.parse_args()
    spark = (SparkSession.builder.appName("insiderwatch-llm-export")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    df = build(spark, config.HDFS_SILVER, config.HDFS_GOLD)
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(a.out)
    n = spark.read.option("header", True).csv(a.out).count()
    print(f"wrote {n:,} 8-K rows to {a.out}")
    spark.stop()


if __name__ == "__main__":
    main()
