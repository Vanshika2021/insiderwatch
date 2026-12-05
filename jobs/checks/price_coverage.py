"""Coverage of silver_prices, and how well silver_trades matches it.

  spark-submit --master 'local[4]' --deploy-mode client --driver-memory 1600m \
    --py-files config.py jobs/checks/price_coverage.py

"Near" = the closest trading day within +/-NEAR_DAYS calendar days of trans_date.
"Full coverage" = first date in the first week of START_YEAR and last date in the last week of END_YEAR.
"""
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

import config

NEAR_DAYS = 3
FULL_FIRST = f"{config.START_YEAR}-01-09"
FULL_LAST = f"{config.END_YEAR}-12-24"
SPOTLIGHT = ["SPY", "AAPL", "AEP", "UNM"]
VALUE_OUTLIER = 1e9  # trades above this are data-entry errors (total entered as price)


def pct(a, b):
    return f"{100.0 * a / b:.1f}%" if b else "n/a"


def main():
    spark = (SparkSession.builder.appName("insiderwatch-price-coverage")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    p = spark.read.parquet(f"{config.HDFS_SILVER}/silver_prices").select("ticker", "date")
    t = spark.read.parquet(f"{config.HDFS_SILVER}/silver_trades")

    # --- per-ticker coverage
    cov = (p.groupBy("ticker").agg(F.min("date").alias("first"), F.max("date").alias("last"),
                                   F.count("*").alias("days"))
           .withColumn("years", F.datediff("last", "first") / 365.25)).cache()
    spy_days = cov.where("ticker = 'SPY'").first()["days"]
    n = cov.count()
    full = cov.where(f"first <= '{FULL_FIRST}' AND last >= '{FULL_LAST}'")
    print(f"SPY rows: {spy_days}")
    print(f"tickers: {n} | full coverage: {full.count()} | full and >=95% of SPY days: "
          f"{full.where(F.col('days') >= 0.95 * spy_days).count()}")
    print(f"total rows: {p.count()}")

    print("\nYEARS_HIST")
    bins = [(0, 1), (1, 3), (3, 5), (5, 8), (8, 11)]
    for lo, hi in bins:
        c = cov.where((F.col("years") >= lo) & (F.col("years") < hi if hi < 11 else F.lit(True))).count()
        print(f"{lo}-{hi}\t{c}\t{pct(c, n)}")

    print("\nSPOTLIGHT")
    for r in cov.where(F.col("ticker").isin(SPOTLIGHT)).orderBy("ticker").collect():
        print(f"{r.ticker}\t{r.first}\t{r.last}\t{r.days}")
    print("days per year (median ticker):", cov.selectExpr("percentile_approx(days / greatest(years, 1/365.25), 0.5)").first()[0])

    # --- trade -> price matching (trades dated inside the price window only)
    t = (t.where(F.year("trans_date").between(config.START_YEAR, config.END_YEAR))
         .select("ticker", "trans_date", "value")).cache()
    nt = t.count()
    print(f"\nTRADES in {config.START_YEAR}-{config.END_YEAR}: {nt} | null ticker: {t.where('ticker IS NULL').count()}")

    tt = t.where("ticker IS NOT NULL").select("ticker").distinct()
    pt = cov.select("ticker")
    found = tt.join(pt, "ticker", "left_semi").count()
    print(f"distinct trade tickers: {tt.count()} | found in prices: {found} ({pct(found, tt.count())})")

    # Distinct (ticker, trans_date) pairs -> offset to the closest trading day within +/-NEAR_DAYS.
    pairs = t.where("ticker IS NOT NULL").select("ticker", "trans_date").distinct()
    cand = (pairs.withColumn("off", F.explode(F.sequence(F.lit(-NEAR_DAYS), F.lit(NEAR_DAYS))))
            .withColumn("date", F.date_add("trans_date", F.col("off"))))
    hit = (cand.join(p, ["ticker", "date"])
           .groupBy("ticker", "trans_date").agg(F.min(F.abs("off")).alias("dist")))
    m = t.join(hit, ["ticker", "trans_date"], "left").cache()

    ok_value = F.col("value").isNotNull() & (F.col("value") <= VALUE_OUTLIER)
    agg = m.agg(
        F.sum(F.when(F.col("dist") == 0, 1).otherwise(0)).alias("exact"),
        F.sum(F.when(F.col("dist").isNotNull(), 1).otherwise(0)).alias("near"),
        F.sum("value").alias("v_all"),
        F.sum(F.when(F.col("dist") == 0, F.col("value"))).alias("v_exact"),
        F.sum(F.when(F.col("dist").isNotNull(), F.col("value"))).alias("v_near"),
        F.sum(F.when(ok_value, F.col("value"))).alias("v_all_c"),
        F.sum(F.when(ok_value & (F.col("dist") == 0), F.col("value"))).alias("v_exact_c"),
        F.sum(F.when(ok_value & F.col("dist").isNotNull(), F.col("value"))).alias("v_near_c"),
    ).first()
    print(f"trades with price on trans_date: {agg.exact} ({pct(agg.exact, nt)}) | "
          f"within +/-{NEAR_DAYS}d: {agg.near} ({pct(agg.near, nt)})")
    print(f"value with price on trans_date: {pct(agg.v_exact, agg.v_all)} | within +/-{NEAR_DAYS}d: "
          f"{pct(agg.v_near, agg.v_all)} | total ${agg.v_all / 1e9:,.1f}B")
    print(f"value excl >$1B outliers: on date {pct(agg.v_exact_c, agg.v_all_c)} | within +/-{NEAR_DAYS}d: "
          f"{pct(agg.v_near_c, agg.v_all_c)} | total ${agg.v_all_c / 1e9:,.1f}B")
    dist = m.where("dist IS NOT NULL").groupBy("dist").count().orderBy("dist").collect()
    print("match distance (days: trades):", ", ".join(f"{r.dist}: {r['count']}" for r in dist))

    # --- top unmatched tickers: no price at all in silver_prices
    full_t = spark.read.parquet(f"{config.HDFS_SILVER}/silver_trades").where(
        F.year("trans_date").between(config.START_YEAR, config.END_YEAR))
    w = Window.partitionBy("ticker").orderBy(F.desc("n"))
    names = (full_t.groupBy("ticker", "issuer_name").agg(F.count("*").alias("n"))
             .withColumn("rn", F.row_number().over(w)).where("rn = 1").select("ticker", "issuer_name"))
    um = (full_t.where("ticker IS NOT NULL").join(pt, "ticker", "left_anti")
          .groupBy("ticker").agg(F.count("*").alias("trades"), F.min("trans_date").alias("first_trade"),
                                 F.max("trans_date").alias("last_trade"))
          .join(names, "ticker").orderBy(F.desc("trades")))
    print(f"\nUNMATCHED tickers: {um.count()} covering {um.agg(F.sum('trades')).first()[0]} trades")
    for r in um.limit(20).collect():
        print(f"{r.ticker}\t{r.trades}\t{r.first_trade}\t{r.last_trade}\t{r.issuer_name}")
    spark.stop()


if __name__ == "__main__":
    main()
