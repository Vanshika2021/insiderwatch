"""Phase 1: raw SEC Form 345 + Stooq + SEC tickers -> silver Parquet.

silver_trades: one row per Form 4 non-derivative open-market purchase (P) or sale (S).
silver_prices: Stooq daily close/volume per ticker, START_YEAR..END_YEAR.

Run on the master (user memory is capped at 3 GiB there):
  spark-submit --master 'local[4]' --deploy-mode client --driver-memory 1600m \
    --py-files config.py jobs/ingest_clean.py --quarters 2025q4
"""
import argparse
from functools import reduce

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, MapType, StringType, StructField, StructType

import config

SEC_DATE = "dd-MMM-yyyy"  # e.g. 31-OCT-2025 (Spark parses month names case-insensitively)
BAD_SYMBOLS = ["", "NONE", "N/A", "NA", "-"]


def read_tsv(spark, quarters, name):
    # One read per quarter, unioned by name: SEC added columns over time (e.g. AFF10B5ONE in
    # 2023), and a multi-path CSV read would map every file onto the first file's header by
    # position. Missing columns become null.
    # All columns as strings; quote="" because SEC TSVs are not quoted and names contain '"'.
    dfs = [spark.read.option("sep", "\t").option("header", True).option("quote", "")
           .csv(f"{config.HDFS_RAW}/form345/{q}/{name}.tsv").withColumn("quarter", F.lit(q))
           for q in quarters]
    return reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), dfs)


def read_tickers(spark):
    """SEC company_tickers.json -> (cik, sec_ticker). A CIK can list several tickers;
    keep the first one SEC lists (lowest key), which is the primary listing."""
    entry = StructType([StructField("cik_str", LongType()), StructField("ticker", StringType())])
    raw = spark.read.text(f"{config.HDFS_RAW}/tickers/", wholetext=True)
    m = raw.select(F.explode(F.from_json("value", MapType(StringType(), entry))).alias("k", "v"))
    w = Window.partitionBy("cik").orderBy(F.col("k").cast("int"))
    return (m.select(F.col("v.cik_str").alias("cik"), F.upper("v.ticker").alias("sec_ticker"), "k")
            .withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn", "k"))


def build_trades(spark, quarters):
    sub = read_tsv(spark, quarters, "SUBMISSION")
    own = read_tsv(spark, quarters, "REPORTINGOWNER")
    tr = read_tsv(spark, quarters, "NONDERIV_TRANS")

    sub = (sub.where(F.col("DOCUMENT_TYPE").isin("4", "4/A"))
           .select("ACCESSION_NUMBER", "quarter",
                   F.to_date("FILING_DATE", SEC_DATE).alias("filing_date"),
                   F.to_date("PERIOD_OF_REPORT", SEC_DATE).alias("period_of_report"),
                   F.col("DOCUMENT_TYPE").alias("document_type"),
                   (F.col("DOCUMENT_TYPE") == "4/A").alias("is_amendment"),
                   F.col("ISSUERCIK").cast("long").alias("issuer_cik"),
                   F.col("ISSUERNAME").alias("issuer_name"),
                   F.upper(F.trim("ISSUERTRADINGSYMBOL")).alias("issuer_symbol"),
                   (F.col("AFF10B5ONE") == "1").alias("aff_10b5_1")))

    # Joint filings list several reporting owners per accession. Keep one row per trade:
    # the lowest-CIK owner as the named owner, role flags OR'd across all owners.
    rel = F.coalesce(F.col("RPTOWNER_RELATIONSHIP"), F.lit(""))
    own = (own.withColumn("owner_cik", F.col("RPTOWNERCIK").cast("long"))
           .withColumn("o", F.struct("owner_cik", F.col("RPTOWNERNAME").alias("owner_name"),
                                     F.col("RPTOWNER_TITLE").alias("owner_title")))
           .groupBy("ACCESSION_NUMBER")
           .agg(F.min("o").alias("o"),
                F.count("*").alias("n_reporting_owners"),
                F.max(rel.contains("Officer")).alias("is_officer"),
                F.max(rel.contains("Director")).alias("is_director"),
                F.max(rel.contains("TenPercentOwner")).alias("is_ten_pct_owner"),
                F.max(rel.contains("Other")).alias("is_other"))
           .select("ACCESSION_NUMBER", "o.*", "n_reporting_owners",
                   "is_officer", "is_director", "is_ten_pct_owner", "is_other")
           .withColumn("owner_role",
                       F.when(F.col("is_officer"), "officer")
                        .when(F.col("is_director"), "director")
                        .when(F.col("is_ten_pct_owner"), "10% owner")
                        .otherwise("other")))

    tr = (tr.where(F.col("TRANS_CODE").isin("P", "S"))
          .select("ACCESSION_NUMBER",
                  F.col("NONDERIV_TRANS_SK").cast("long").alias("trans_sk"),
                  F.col("SECURITY_TITLE").alias("security_title"),
                  F.to_date("TRANS_DATE", SEC_DATE).alias("trans_date"),
                  F.col("TRANS_CODE").alias("trans_code"),
                  F.col("TRANS_ACQUIRED_DISP_CD").alias("acquired_disposed"),
                  F.col("TRANS_SHARES").cast("double").alias("shares"),
                  F.col("TRANS_PRICEPERSHARE").cast("double").alias("price"),
                  F.col("SHRS_OWND_FOLWNG_TRANS").cast("double").alias("shares_owned_after"),
                  F.col("DIRECT_INDIRECT_OWNERSHIP").alias("direct_indirect")))

    filings = sub.join(own, "ACCESSION_NUMBER")

    # Latest amendment: a 4/A restates the whole filing but the data set has no link to the
    # original accession. Group filings by (issuer, owner, period of report); when a group
    # contains a 4/A, keep only its latest filing. Groups without a 4/A keep every filing,
    # since one owner can file several original Form 4s for the same period.
    g = Window.partitionBy("issuer_cik", "owner_cik", "period_of_report")
    latest = g.orderBy(F.desc("filing_date"), F.desc("ACCESSION_NUMBER"))
    filings = (filings.withColumn("grp_has_amend", F.max("is_amendment").over(g))
               .withColumn("rn", F.row_number().over(latest))
               .where(~F.col("grp_has_amend") | (F.col("rn") == 1))
               .drop("grp_has_amend", "rn"))

    tickers = read_tickers(spark)
    symbol_ok = F.col("issuer_symbol").isNotNull() & ~F.col("issuer_symbol").isin(BAD_SYMBOLS)
    trades = (tr.join(filings, "ACCESSION_NUMBER")
              .where(F.col("shares").isNotNull() & F.col("price").isNotNull())
              .join(F.broadcast(tickers), F.col("issuer_cik") == tickers.cik, "left")
              .withColumn("ticker", F.coalesce("sec_ticker", F.when(symbol_ok, F.col("issuer_symbol"))))
              .withColumn("value", F.col("shares") * F.col("price"))
              .withColumnRenamed("ACCESSION_NUMBER", "accession_number"))

    return trades.select(
        "accession_number", "trans_sk", "filing_date", "period_of_report", "trans_date",
        "document_type", "is_amendment", "issuer_cik", "issuer_name", "issuer_symbol", "ticker",
        "owner_cik", "owner_name", "owner_title", "owner_role", "is_officer", "is_director",
        "is_ten_pct_owner", "is_other", "n_reporting_owners", "security_title", "trans_code",
        "acquired_disposed", "shares", "price", "value", "shares_owned_after", "direct_indirect",
        "aff_10b5_1", "quarter")


def build_prices(spark):
    cols = ["ticker", "per", "date", "time", "open", "high", "low", "close", "vol", "openint",
            "market", "source_file"]
    schema = StructType([StructField(c, StringType()) for c in cols])
    p = spark.read.csv(f"{config.HDFS_RAW}/stooq/", header=True, schema=schema)
    p = (p.select(F.upper(F.regexp_replace(F.trim("ticker"), r"(?i)\.US$", "")).alias("ticker"),
                  F.to_date("date", "yyyyMMdd").alias("date"),
                  F.col("close").cast("double").alias("close"),
                  F.col("vol").cast("double").alias("volume"))
         .where(F.year("date").between(config.START_YEAR, config.END_YEAR))
         .where(F.col("close").isNotNull())
         .dropDuplicates(["ticker", "date"])
         .withColumn("year", F.year("date")))
    return p


def show(name, df):
    df = df.cache()
    print(f"\n===== {name}: {df.count():,} rows")
    df.show(5, truncate=40, vertical=False)
    return df


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--quarters", default="2025q4", help="comma-separated, e.g. 2025q3,2025q4")
    ap.add_argument("--tables", default="trades,prices")
    a = ap.parse_args()
    quarters = [q.strip() for q in a.quarters.split(",")]
    tables = set(a.tables.split(","))

    spark = (SparkSession.builder.appName("insiderwatch-ingest-clean")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             # A few filings have typo dates before 1582 (e.g. year 0025); store them as parsed.
             .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    if "trades" in tables:
        t = show("silver_trades", build_trades(spark, quarters))
        t.groupBy("trans_code", "owner_role").count().orderBy("trans_code", "owner_role").show()
        print("null ticker:", t.where("ticker IS NULL").count(),
              "| null trans_date:", t.where("trans_date IS NULL").count(),
              "| price == 0:", t.where("price = 0").count(),
              "| trans_date before 2000:", t.where("trans_date < '2000-01-01'").count())
        t.write.mode("overwrite").partitionBy("quarter").parquet(f"{config.HDFS_SILVER}/silver_trades")

    if "prices" in tables:
        p = show("silver_prices", build_prices(spark))
        p.write.mode("overwrite").partitionBy("year").parquet(f"{config.HDFS_SILVER}/silver_prices")

    spark.stop()


if __name__ == "__main__":
    main()
