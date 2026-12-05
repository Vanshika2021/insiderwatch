"""raw form_idx + submissions -> silver_events: one row per 8-K / 8-K/A filing per filer CIK.

form_idx gives cik, company, form, filing date and accession (from the file path).
submissions.jsonl gives the 8-K item codes. Main lines (CIK##########.json) hold them under
filings.recent; overflow lines (CIK##########-submissions-001.json) hold the same arrays at the
top level and carry no cik field, so the CIK comes from _file.

  spark-submit --master 'local[4]' --deploy-mode client --driver-memory 1600m \
    --py-files config.py,jobs/tickers.py jobs/build_events.py
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

import config
from tickers import pick_tickers, sec_tickers

# e.g. "8-K   1 800 FLOWERS COM INC   1084869   2024-01-02  edgar/data/1084869/0001437749-24-000106.txt"
IDX_LINE = r"^(8-K(?:/A)?)\s+(.*?)\s+(\d+)\s+(\d{4}-\d{2}-\d{2})\s+edgar/data/\d+/([0-9-]+)\.txt"

_arr = ArrayType(StringType())
_filings = StructType([StructField(c, _arr) for c in ["accessionNumber", "form", "items"]])
SUBMISSIONS_SCHEMA = StructType(
    [StructField("cik", StringType()), StructField("tickers", _arr),
     StructField("filings", StructType([StructField("recent", _filings)])), StructField("_file", StringType())]
    + [StructField(c, _arr) for c in ["accessionNumber", "form", "items"]])


def read_index(spark):
    lines = spark.read.text(f"{config.HDFS_RAW}/form_idx/").where(F.col("value").rlike(r"^8-K(/A)?\s"))
    g = lambda i: F.regexp_extract("value", IDX_LINE, i)
    return (lines.select(g(1).alias("form"), F.trim(g(2)).alias("company"), g(3).cast("long").alias("cik"),
                         F.to_date(g(4)).alias("filing_date"), g(5).alias("accession_number"))
            .where(F.col("accession_number") != "").distinct())


def read_submissions(spark):
    s = spark.read.schema(SUBMISSIONS_SCHEMA).json(f"{config.HDFS_RAW}/submissions/")
    cik = F.coalesce(F.col("cik").cast("long"),
                     F.regexp_extract("_file", r"CIK(\d{10})", 1).cast("long"))
    arr = lambda c: F.coalesce(F.col(f"filings.recent.{c}"), F.col(c))
    items = (s.select(cik.alias("cik"),
                      F.explode(F.arrays_zip(arr("accessionNumber").alias("a"), arr("form").alias("f"),
                                             arr("items").alias("i"))).alias("z"))
             .where(F.col("z.f").isin("8-K", "8-K/A"))
             .select("cik", F.col("z.a").alias("accession_number"),
                     F.when(F.col("z.i") != "", F.col("z.i")).alias("items"))
             .dropDuplicates(["cik", "accession_number"]))
    # Tickers listed in the company's own submissions file (main lines only).
    tick = (s.where(F.col("cik").isNotNull())
            .select(F.col("cik").cast("long").alias("cik"), F.posexplode("tickers").alias("pos", "ticker"))
            .select("cik", F.upper(F.trim("ticker")).alias("ticker"), (1000 + F.col("pos")).alias("rank"),
                    F.lit("submissions").alias("source")))
    return items, tick


def main():
    spark = SparkSession.builder.appName("insiderwatch-build-events").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    idx = read_index(spark).cache()
    items, sub_tick = read_submissions(spark)
    ev = idx.join(items, ["cik", "accession_number"], "left")

    ciks = idx.select("cik").distinct()
    cands = (sec_tickers(spark).withColumn("source", F.lit("sec_map")).join(ciks, "cik", "left_semi")
             .unionByName(sub_tick.join(ciks, "cik", "left_semi")))
    ev = (ev.join(pick_tickers(spark, cands), "cik", "left")
          .withColumn("item_codes", F.split("items", ","))
          .withColumn("year", F.year("filing_date"))
          .select("cik", "company", "form", "filing_date", "accession_number", "items", "item_codes",
                  "ticker", "ticker_source", "has_prices", "year")).cache()

    n = ev.count()
    print(f"\n===== silver_events: {n:,} rows")
    ev.show(5, truncate=40)
    ev.groupBy("year").pivot("form", ["8-K", "8-K/A"]).count().orderBy("year").show()
    print("with items:", ev.where("items IS NOT NULL").count(), "| with ticker:", ev.where("ticker IS NOT NULL").count(),
          "| ticker with prices:", ev.where("has_prices").count())
    ev.groupBy("ticker_source").count().orderBy("ticker_source").show()
    (ev.select(F.explode("item_codes").alias("item")).groupBy("item").count()
     .orderBy(F.desc("count")).show(12))
    ev.write.mode("overwrite").partitionBy("year").parquet(f"{config.HDFS_SILVER}/silver_events")
    spark.stop()


if __name__ == "__main__":
    main()
