"""Phase 5f Step 1a: tickers with trades but no prices (price_flag = no_close), ranked by trade $ value.

Writes missing_tickers.csv (ticker, issuer_cik, issuer, trades, value, first/last trade, 8-Ks) and
trade_prices.csv (ticker, trans_date, price) for those tickers, used to check a second price source against the
Form 4 trade prices (a ticker symbol can be reused by another company).

  IW_RUN=full spark-submit --master yarn --deploy-mode client --driver-memory 1g --executor-memory 4g \
    --num-executors 4 --py-files config.py jobs/analysis/phase5f_missing.py --out ~/iw_phase5f --top 300
"""
import argparse
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import config


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--top", type=int, default=300)
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)
    spark = (SparkSession.builder.appName("insiderwatch-phase5f-missing")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    a = spark.read.parquet(f"{config.HDFS_GOLD}/alerts_v2").where(
        F.col("trans_date").between("2015-01-01", "2025-12-31"))
    tot = a.agg(F.count("*").alias("n"), F.sum("value").alias("v")).first()
    nc = a.where(F.col("price_flag") == "no_close")
    ev = (spark.read.parquet(f"{config.HDFS_SILVER}/silver_events").where(~F.col("has_prices"))
          .groupBy("cik").agg(F.count("*").alias("n_8k")).withColumnRenamed("cik", "issuer_cik"))
    by = (nc.groupBy("ticker", "issuer_cik")
          .agg(F.first("issuer_name").alias("issuer"), F.count("*").alias("trades"), F.sum("value").alias("value"),
               F.min("trans_date").alias("first_trade"), F.max("trans_date").alias("last_trade"),
               F.sum(F.col("days_to_event").isNotNull().cast("int")).alias("linked_trades"))
          .join(ev, "issuer_cik", "left").orderBy(F.desc("value")).cache())
    s = by.agg(F.count("*").alias("tickers"), F.sum("trades").alias("trades"), F.sum("value").alias("value")).first()
    print(f"all trades {tot.n:,} (${tot.v / 1e9:,.1f}B); no_close: {s.trades:,} trades (${s.value / 1e9:,.1f}B) "
          f"in {s.tickers:,} (ticker, issuer) pairs")
    top = by.limit(args.top).toPandas()
    print(f"top {args.top}: {top.trades.sum():,} trades, ${top.value.sum() / 1e9:,.2f}B")
    print(top.head(30).to_string())
    top.to_csv(os.path.join(args.out, "missing_tickers.csv"), index=False)
    tp = (nc.join(F.broadcast(spark.createDataFrame(top[["ticker"]])), "ticker")
          .groupBy("ticker", "trans_date").agg(F.expr("percentile_approx(price, 0.5)").alias("price"))
          .where(F.col("price") > 0).toPandas())
    tp.to_csv(os.path.join(args.out, "trade_prices.csv"), index=False)
    print(f"trade_prices.csv: {len(tp):,} (ticker, date) rows")
    print("summary:", s.asDict(), tot.asDict())
    spark.stop()


if __name__ == "__main__":
    main()
