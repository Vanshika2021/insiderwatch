"""silver_trades -> slim TSV for the Hadoop Streaming routine/opportunistic job.

One line per distinct (owner_cik, year, month) with a trade dated in START..END year;
no header. Output: insider/shared/mr_input/.

  spark-submit --master 'local[4]' --deploy-mode client --driver-memory 1600m \
    --py-files config.py jobs/export_mr_input.py --start 2021 --end 2025
"""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import config


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", type=int, default=config.MIN_YEAR)
    ap.add_argument("--end", type=int, default=config.END_YEAR)
    a = ap.parse_args()

    spark = (SparkSession.builder.appName("insiderwatch-export-mr-input")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    t = spark.read.parquet(f"{config.HDFS_SILVER}/silver_trades")
    out = (t.select("owner_cik", F.year("trans_date").alias("year"), F.month("trans_date").alias("month"))
           .where(F.col("year").between(a.start, a.end) & F.col("owner_cik").isNotNull())
           .distinct()
           .orderBy("owner_cik", "year", "month"))
    out = out.cache()
    print(f"\n===== mr_input: {out.count():,} lines, {out.select('owner_cik').distinct().count():,} insiders")
    out.show(5)
    out.coalesce(4).write.mode("overwrite").option("sep", "\t").csv(config.HDFS_MR_INPUT)
    spark.stop()


if __name__ == "__main__":
    main()
