"""Phase 5d Part B: look up SEC enforcement cases in our data.

For each case: (1) every raw Form 3/4/5 filing where a reporting owner's name matches (all transaction codes,
so non-P/S filers are visible too), (2) the issuer as it appears in SUBMISSION, (3) that owner's P/S trades in
silver_trades and gold/alerts (scores, linked 8-K, abnormal returns) plus the footnote plan flag
(gold/plan_flags), (4) the issuer's 8-Ks in the case window with ar_5 / material.
Writes <case>_*.csv to --out and prints everything.

  IW_RUN=full PYTHONPATH=~/iw_pylibs spark-submit --master yarn --deploy-mode client --driver-memory 1g \
    --executor-memory 4g --num-executors 4 --py-files config.py,jobs/ingest_clean.py,jobs/tickers.py jobs/analysis/cases.py
"""
import argparse
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import config
from ingest_clean import read_tsv

CASES = {
    "peizer": {"owner": "PEIZER|ACUITAS", "issuer": "ONTRAK", "window": ("2021-01-01", "2021-12-31")},
    "peterman": {"owner": "PETERMAN", "issuer": "COMTECH", "window": ("2023-07-01", "2024-12-31")},
    "garelick": {"owner": "GARELICK", "issuer": "DIGITAL WORLD|TRUMP MEDIA", "window": ("2021-06-01", "2022-12-31")},
}
ALERT_COLS = ["accession_number", "trans_sk", "ticker", "issuer_name", "owner_name", "owner_role", "trans_code",
              "trans_date", "shares", "price", "value", "price_flag", "aff_10b5_1", "plan_text", "label",
              "rule_score", "ml_score", "strong_alert", "days_to_event", "event_filing_date", "event_items",
              "event_ar_5", "event_material", "direction_match", "ar_5", "ar_20", "ar_60"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.expanduser("~/iw_phase5d/cases"))
    out = ap.parse_args().out
    os.makedirs(out, exist_ok=True)
    spark = (SparkSession.builder.appName("insiderwatch-phase5d-cases")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    quarters = [f"{y}q{q}" for y in range(config.START_YEAR, config.END_YEAR + 1) for q in range(1, 5)]

    own = read_tsv(spark, quarters, "REPORTINGOWNER").select(
        "ACCESSION_NUMBER", F.col("RPTOWNERCIK").cast("long").alias("owner_cik"), F.upper("RPTOWNERNAME").alias("rpt_name"),
        "RPTOWNER_RELATIONSHIP", "RPTOWNER_TITLE").cache()
    sub = read_tsv(spark, quarters, "SUBMISSION").select(
        "ACCESSION_NUMBER", "DOCUMENT_TYPE", F.to_date("FILING_DATE", "dd-MMM-yyyy").alias("filing_date"),
        F.col("ISSUERCIK").cast("long").alias("issuer_cik"), F.upper("ISSUERNAME").alias("issuer_name"),
        F.col("ISSUERTRADINGSYMBOL").alias("symbol"), "quarter").cache()
    ntr = read_tsv(spark, quarters, "NONDERIV_TRANS").select(
        "ACCESSION_NUMBER", F.col("NONDERIV_TRANS_SK").cast("long").alias("trans_sk"), "TRANS_CODE",
        F.to_date("TRANS_DATE", "dd-MMM-yyyy").alias("trans_date"), F.col("TRANS_SHARES").cast("double").alias("shares"),
        F.col("TRANS_PRICEPERSHARE").cast("double").alias("price"))
    dtr = read_tsv(spark, quarters, "DERIV_TRANS").select("ACCESSION_NUMBER", "TRANS_CODE")
    alerts = spark.read.parquet(f"{config.HDFS_GOLD}/alerts")
    flags = spark.read.parquet(f"{config.HDFS_GOLD}/plan_flags").select("accession_number", "trans_sk", "plan_text")
    silver = spark.read.parquet(f"{config.HDFS_SILVER}/silver_trades")
    ev = (spark.read.parquet(f"{config.HDFS_SILVER}/silver_events").select("cik", "accession_number", "form", "filing_date", "items")
          .join(spark.read.parquet(f"{config.HDFS_GOLD}/event_returns").select("cik", "accession_number", "ar_5", "material"),
                ["cik", "accession_number"], "left"))

    for name, c in CASES.items():
        print(f"\n################ {name}: owner ~ {c['owner']} | issuer ~ {c['issuer']}")
        filings = own.where(F.col("rpt_name").rlike(c["owner"])).join(sub, "ACCESSION_NUMBER")
        print("raw filings by owner name (all quarters, all form types):")
        (filings.groupBy("owner_cik", "rpt_name", "issuer_cik", "issuer_name", "symbol", "DOCUMENT_TYPE")
         .agg(F.count("*").alias("filings"), F.min("filing_date").alias("first"), F.max("filing_date").alias("last"))
         .orderBy("owner_cik", "issuer_cik", "DOCUMENT_TYPE").show(50, truncate=False))
        filings.select("owner_cik", "rpt_name", "RPTOWNER_RELATIONSHIP", "RPTOWNER_TITLE").distinct().show(truncate=False)
        accs = filings.select("ACCESSION_NUMBER").distinct()
        print("transaction codes in those filings (non-derivative / derivative):")
        ntr.join(accs, "ACCESSION_NUMBER").groupBy("TRANS_CODE").count().orderBy("TRANS_CODE").show()
        dtr.join(accs, "ACCESSION_NUMBER").groupBy("TRANS_CODE").count().orderBy("TRANS_CODE").show()
        raw = (ntr.join(filings.select("ACCESSION_NUMBER", "rpt_name", "issuer_name", "symbol", "DOCUMENT_TYPE", "filing_date"),
                        "ACCESSION_NUMBER").orderBy("trans_date"))
        raw.toPandas().to_csv(f"{out}/{name}_raw_trans.csv", index=False)
        raw.show(60, truncate=False)

        print("issuer in SUBMISSION:")
        iss = sub.where(F.col("issuer_name").rlike(c["issuer"]))
        (iss.groupBy("issuer_cik", "issuer_name", "symbol").agg(F.count("*").alias("filings"),
                                                              F.min("filing_date").alias("first"), F.max("filing_date").alias("last"))
         .orderBy("issuer_cik").show(truncate=False))
        ciks = [r.issuer_cik for r in iss.select("issuer_cik").distinct().collect()]
        print("issuer P/S trades in silver_trades / alerts:", silver.where(F.col("issuer_cik").isin(ciks)).count(),
              "/", alerts.where(F.col("issuer_cik").isin(ciks)).count())
        silver.where(F.col("issuer_cik").isin(ciks)).groupBy("ticker", "price_flag").count().show()

        mine = accs.withColumnRenamed("ACCESSION_NUMBER", "accession_number")
        s = (silver.join(mine, "accession_number")
             .select("accession_number", "trans_sk", "ticker", "owner_name", "trans_code", "trans_date", "shares", "price",
                     "value", "price_flag", "aff_10b5_1").orderBy("trans_date"))
        print("silver_trades rows for these filings:", s.count())
        a = (alerts.join(mine, "accession_number").join(flags, ["accession_number", "trans_sk"], "left")
             .select(*ALERT_COLS).orderBy("trans_date"))
        a.toPandas().to_csv(f"{out}/{name}_alerts.csv", index=False)
        print("alerts rows for these filings:", a.count())
        a.show(80, truncate=False)

        e = (ev.where(F.col("cik").isin(ciks) & F.col("filing_date").between(*c["window"]))
             .orderBy("filing_date"))
        e.toPandas().to_csv(f"{out}/{name}_8k.csv", index=False)
        print("issuer 8-Ks in window:")
        e.show(60, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
