"""CIK -> ticker mapping shared by the silver jobs.

Each job builds candidate (cik, ticker, rank) rows; pick_tickers keeps, per CIK, the
lowest-rank candidate that has prices in silver_prices, else the lowest-rank candidate.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, MapType, StringType, StructField, StructType

import config

BAD_SYMBOLS = ["", "NONE", "N/A", "NA", "-"]


def sec_tickers(spark):
    """SEC company_tickers.json -> (cik, ticker, rank). rank is SEC's listing order within a
    CIK (0 = first listed); a CIK can have several tickers (share classes, renames)."""
    entry = StructType([StructField("cik_str", LongType()), StructField("ticker", StringType())])
    raw = spark.read.text(f"{config.HDFS_RAW}/tickers/", wholetext=True)
    m = raw.select(F.explode(F.from_json("value", MapType(StringType(), entry))).alias("k", "v"))
    w = Window.partitionBy("cik").orderBy(F.col("k").cast("int"))
    return (m.select(F.col("v.cik_str").alias("cik"), F.upper(F.trim("v.ticker")).alias("ticker"), "k")
            .withColumn("rank", F.row_number().over(w) - 1).drop("k"))


def clean_symbol(col):
    s = F.upper(F.trim(col))
    return F.when(s.isNotNull() & ~s.isin(BAD_SYMBOLS), s)


def pick_tickers(spark, cands):
    """cands: (cik, ticker, rank, source) -> (cik, ticker, ticker_source, has_prices).
    Lower rank wins; candidates with prices beat those without."""
    priced = (spark.read.parquet(f"{config.HDFS_SILVER}/silver_prices")
              .select("ticker").distinct().withColumn("has_prices", F.lit(True)))
    w = Window.partitionBy("cik").orderBy(F.desc("has_prices"), "rank", "ticker")
    return (cands.where(F.col("ticker").isNotNull())
            .join(F.broadcast(priced), "ticker", "left").fillna(False, ["has_prices"])
            .withColumn("rn", F.row_number().over(w)).where("rn = 1")
            .select("cik", "ticker", F.col("source").alias("ticker_source"), "has_prices"))
