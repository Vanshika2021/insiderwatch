"""Task C step 1: a slim, downloadable export of the gold layer for the Streamlit dashboard.

Reads gold/alerts_v2 (+ silver_trades for filing date / title / holdings), silver_events + gold/event_returns
and silver_prices, and writes (new paths only) under <run>/export/dashboard/:

  trades/   one row per scored trade: ticker, company, insider, role, dates, P/S, shares, $ value, % of holdings,
            plan flag + plan age, label, rule_score (v2 and v1) and its parts, ml_score, strong_alert (v2, v1),
            the linked 8-K (date, items, ar_5, material, direction match) and the trade's ar_5/20/60.
            Every strong alert (v1 or v2), every trade with rule_score >= --keep-rule and every trade of the
            --keep-tickers is kept; the rest is sampled at --sample-frac (default 1.0 = everything).
  events/   the 8-Ks of the exported issuers with ar_1/5/20 and material.
  prices/   closes for the exported tickers: daily for tickers with a strong alert or in --keep-tickers,
            weekly (last trading day of each week) for the rest, so the file stays small. Column freq = D / W.
  meta/     one JSON line with row counts, the sample fraction and the build time.

Phase 5f tables are used when they exist (Rithwik's PR): silver_prices_supplement adds closes for tickers Stooq lacks,
gold/event_returns_supplement fills 8-K returns / materiality that were missing, and gold/campaign_alerts +
campaign_lots add each trade's campaign (total $, lots) and the separate review_young_plan flag.

Each table is written as a single zstd Parquet file, so the whole folder can be copied with gcloud scp.

  IW_RUN=full spark-submit --master yarn --deploy-mode client --driver-memory 1g --executor-memory 4g \
    --num-executors 4 --py-files config.py jobs/export_dashboard.py
  hdfs dfs -get -f /user/va2652_nyu_edu/insider/shared/full/export/dashboard ~/iw_dashboard_export
  # laptop: gcloud compute scp --recurse nyu-dataproc-m:~/iw_dashboard_export ./dashboard/data \
  #           --tunnel-through-iap --zone us-central1-f --project hpc-dataproc-19b8
"""
import argparse
import json
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import config

CASE_TICKERS = "OTRK,CMTL,DWAC,DJT"   # the three SEC cases (Ontrak, Comtech, DWAC / Trump Media)
MIN_DATE = "2000-01-01"                # drops the ~19 typo dates (year 0025 etc.) that pandas cannot hold

TRADE_COLS = [
    "accession_number", "trans_sk", "ticker", "issuer_cik", "issuer_name", "owner_cik", "owner_name", "owner_role",
    "owner_title", "trans_code", "trans_date", "filing_date", "filing_delay_days", "shares", "price", "value",
    "shares_owned_after", "pct_of_holdings", "price_flag", "aff_10b5_1", "plan", "plan_age_days", "young_plan",
    "label", "insider_median_value", "value_vs_median",
    "rs_event", "rs_proximity", "rs_size", "rs_role", "rs_history", "rs_10b5_1", "rs_young_plan",
    "rule_score", "rule_score_v1", "ml_score", "strong_alert", "strong_alert_v1",
    "days_to_event", "event_accession", "event_form", "event_filing_date", "event_items", "event_ar_5",
    "event_material", "direction_match", "materiality_unknown", "ar_5", "ar_20", "ar_60",
    "review_young_plan", "campaign_value", "campaign_lots", "year",
]


def exists(spark, path):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def add_campaigns(spark, t):
    """review_young_plan and campaign totals from Phase 5f (gold/campaign_alerts via campaign_lots), if built."""
    g = config.HDFS_GOLD
    if not (exists(spark, f"{g}/campaign_alerts") and exists(spark, f"{g}/campaign_lots")):
        print("no Phase 5f campaign tables; review_young_plan left null")
        return (t.withColumn("review_young_plan", F.lit(None).cast("boolean"))
                .withColumn("campaign_value", F.lit(None).cast("double")).withColumn("campaign_lots", F.lit(None).cast("long")))
    c = spark.read.parquet(f"{g}/campaign_alerts").select(
        "campaign_id", "review_young_plan", F.col("total_value").alias("campaign_value"),
        F.col("n_lots").cast("long").alias("campaign_lots"))
    lots = spark.read.parquet(f"{g}/campaign_lots").select("accession_number", "trans_sk", "campaign_id")
    return t.join(lots.join(c, "campaign_id"), ["accession_number", "trans_sk"], "left").drop("campaign_id")


def build_trades(spark, keep_rule, keep_tickers, frac, seed):
    a = spark.read.parquet(f"{config.HDFS_GOLD}/alerts_v2")
    s = (spark.read.parquet(f"{config.HDFS_SILVER}/silver_trades")
         .select("accession_number", "trans_sk", "filing_date", "owner_title", "shares_owned_after"))
    t = (a.join(s, ["accession_number", "trans_sk"], "left")
         .where(F.col("trans_date") >= F.lit(MIN_DATE))
         .withColumn("filing_delay_days", F.datediff("filing_date", "trans_date"))
         # share of the insider's position this trade moved: sold / (held before), bought / (held after)
         .withColumn("pct_of_holdings", F.when(F.col("trans_code") == "S",
                                               F.col("shares") / (F.col("shares_owned_after") + F.col("shares")))
                     .otherwise(F.when(F.col("shares_owned_after") > 0, F.col("shares") / F.col("shares_owned_after"))))
         .withColumn("pct_of_holdings", F.when(F.col("pct_of_holdings").between(0, 1), F.col("pct_of_holdings")))
         .withColumn("year", F.year("trans_date")))
    t = add_campaigns(spark, t)
    keep = (F.col("strong_alert") | F.coalesce("strong_alert_v1", F.lit(False))
            | F.coalesce("review_young_plan", F.lit(False))
            | (F.col("rule_score") >= keep_rule) | F.col("ticker").isin(keep_tickers))
    t = t.withColumn("_keep", keep)
    if frac < 1.0:
        t = t.where(F.col("_keep") | (F.rand(seed) < frac))
    return t.select(*TRADE_COLS, F.col("_keep").alias("always_kept"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sample-frac", type=float, default=1.0, help="share of the other trades to keep")
    ap.add_argument("--keep-rule", type=float, default=50.0, help="always keep trades with rule_score >= this")
    ap.add_argument("--keep-tickers", default=CASE_TICKERS)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()
    keep_tickers = [x.strip().upper() for x in args.keep_tickers.split(",") if x.strip()]
    out = f"{config.HDFS_RUN}/export/dashboard"

    spark = (SparkSession.builder.appName("insiderwatch-export-dashboard")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
             .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
             .config("spark.sql.parquet.compression.codec", "zstd").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    trades = build_trades(spark, args.keep_rule, keep_tickers, args.sample_frac, args.seed).cache()
    n_trades = trades.count()
    trades.coalesce(1).write.mode("overwrite").parquet(f"{out}/trades")

    ciks = trades.select(F.col("issuer_cik").alias("cik")).distinct()
    ev = (spark.read.parquet(f"{config.HDFS_SILVER}/silver_events")
          .select("cik", "company", "ticker", "form", "filing_date", "accession_number", "items", "has_prices")
          .join(spark.read.parquet(f"{config.HDFS_GOLD}/event_returns")
                .select("cik", "accession_number", "ar_1", "ar_5", "ar_20", "material"), ["cik", "accession_number"], "left")
          .join(F.broadcast(ciks), "cik"))
    if exists(spark, f"{config.HDFS_GOLD}/event_returns_supplement"):   # Phase 5f: returns for 8-Ks Stooq lacked
        sup = spark.read.parquet(f"{config.HDFS_GOLD}/event_returns_supplement").select(
            "cik", "accession_number", *[F.col(c).alias(f"s_{c}") for c in ["ar_1", "ar_5", "ar_20", "material"]])
        ev = ev.join(sup, ["cik", "accession_number"], "left")
        for c in ["ar_1", "ar_5", "ar_20", "material"]:
            ev = ev.withColumn(c, F.coalesce(c, f"s_{c}")).drop(f"s_{c}")
    n_events = ev.count()
    ev.coalesce(1).write.mode("overwrite").parquet(f"{out}/events")

    tickers = trades.where(F.col("ticker").isNotNull()).select("ticker").distinct()
    daily = (trades.where(F.col("strong_alert") | F.coalesce("strong_alert_v1", F.lit(False))
                          | F.col("ticker").isin(keep_tickers)).select("ticker")
             .union(spark.createDataFrame([(t,) for t in keep_tickers + ["SPY"]], "ticker string")).distinct())
    p = spark.read.parquet(f"{config.HDFS_SILVER}/silver_prices").select("ticker", "date", "close")
    if exists(spark, f"{config.HDFS_SILVER}/silver_prices_supplement"):  # Phase 5f second source, only days Stooq lacks
        sp = spark.read.parquet(f"{config.HDFS_SILVER}/silver_prices_supplement").select("ticker", "date", "close")
        p = p.unionByName(sp.join(p.select("ticker", "date"), ["ticker", "date"], "left_anti"))
    p_daily = p.join(F.broadcast(daily), "ticker").withColumn("freq", F.lit("D"))
    wk = F.date_trunc("week", "date")
    p_weekly = (p.join(F.broadcast(tickers.join(daily, "ticker", "left_anti")), "ticker")
                .withColumn("wk", wk)
                .groupBy("ticker", "wk").agg(F.max_by("close", "date").alias("close"), F.max("date").alias("date"))
                .select("ticker", "date", "close", F.lit("W").alias("freq")))
    prices = p_daily.unionByName(p_weekly).cache()
    n_prices = prices.count()
    prices.coalesce(1).write.mode("overwrite").parquet(f"{out}/prices")

    meta = {"built_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"), "run": config.RUN or "dev",
            "trades": n_trades, "events": n_events, "prices": n_prices, "sample_frac": args.sample_frac,
            "keep_rule": args.keep_rule, "keep_tickers": keep_tickers,
            "strong_alerts_v2": trades.where("strong_alert").count(),
            "review_young_plan": trades.where("review_young_plan").count(),
            "tickers_daily": daily.count(), "tickers": tickers.count()}
    spark.createDataFrame([(json.dumps(meta),)], "value string").coalesce(1).write.mode("overwrite").text(f"{out}/meta")
    print(json.dumps(meta, indent=2))

    fs = spark._jvm.org.apache.hadoop.fs.Path(out).getFileSystem(spark._jsc.hadoopConfiguration())
    for sub in ["trades", "events", "prices"]:
        size = fs.getContentSummary(spark._jvm.org.apache.hadoop.fs.Path(f"{out}/{sub}")).getLength()
        print(f"{sub}: {size / 1e6:.1f} MB")
    spark.stop()


if __name__ == "__main__":
    main()
