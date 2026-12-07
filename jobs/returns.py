"""silver -> gold: market-adjusted (vs SPY) abnormal returns after 8-K filings and insider trades.

Trading calendar = SPY's trading days. Day 0 = the event date, or the next trading day if the
event falls on a non-trading day. ret_k = close[day k] / close[base] - 1, ar_k = ret_k - spy_ret_k.

event_returns (one row per silver_events row with a priced ticker):
  base = close on day -1, so the filing-day reaction is included: windows [0,+1], [0,+5], [0,+20].
  material = |ar_5| >= 90th percentile of |ar_5| over all events.
trade_returns (one row per silver_trades row, excluding price_flag price_outlier / value_outlier):
  base = close on day 0 (the trade day), i.e. what happens after the trade: (0,+5], (0,+20], (0,+60].
  Two more benchmarks for k = 20, 60:
  ar_ew_k: vs an equal-weighted market index of all silver_prices tickers (daily mean return of
           stocks with previous close >= $1 and |daily return| <= 50%, chained into an index).
  ar_mm_k: market model vs SPY, ret_k - (alpha * k + beta * spy_ret_k), with alpha / beta from an OLS
           of the stock's daily returns on SPY's over trading days -250..-30 before day 0
           (>= 120 days with both returns, else null).

A return is null when any close it needs is missing (no carry-forward).

  spark-submit --master 'local[4]' --deploy-mode client --driver-memory 1600m \
    --py-files config.py jobs/returns.py --tables events,trades
"""
import argparse

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

import config

EVENT_BASE, EVENT_HORIZONS = -1, [1, 5, 20]
TRADE_BASE, TRADE_HORIZONS = 0, [5, 20, 60]
MATERIAL_PCT = 0.90
EXCLUDED_FLAGS = ["price_outlier", "value_outlier"]
BENCH_HORIZONS = [20, 60]          # horizons that also get ar_ew_k and ar_mm_k
EW_MIN_PRICE, EW_MAX_ABS_RET = 1.0, 0.5
MM_WINDOW, MM_MIN_DAYS = (-250, -30), 120


def calendar(spark):
    """(idx, date) for SPY trading days, and (date -> day0 idx) for every calendar date."""
    p = spark.read.parquet(f"{config.HDFS_SILVER}/silver_prices")
    spy = p.where("ticker = 'SPY'").select("date", "close")
    cal = spy.select("date", (F.row_number().over(Window.orderBy("date")) - 1).alias("idx"))
    bounds = cal.agg(F.min("date").alias("lo"), F.max("date").alias("hi"))
    days = bounds.select(F.explode(F.sequence("lo", "hi")).alias("event_date"))
    w = Window.orderBy("event_date").rowsBetween(0, Window.unboundedFollowing)
    day0 = (days.join(cal, days.event_date == cal.date, "left")
            .select("event_date", F.first("idx", ignorenulls=True).over(w).alias("d0")))
    spy_px = spy.join(cal, "date").select("idx", F.col("close").alias("spy"))
    px = p.join(F.broadcast(cal), "date").select("ticker", "idx", "close")
    return cal, F.broadcast(day0), F.broadcast(spy_px), px


def daily_returns(px):
    """(ticker, idx, prev_close, r): close-to-close return where the previous trading day has a close."""
    w = Window.partitionBy("ticker").orderBy("idx")
    return (px.withColumn("prev_idx", F.lag("idx").over(w)).withColumn("prev_close", F.lag("close").over(w))
            .where(F.col("prev_idx") == F.col("idx") - 1)
            .select("ticker", "idx", "prev_close", (F.col("close") / F.col("prev_close") - 1).alias("r")))


def ew_index(spark, dr, cal):
    """(idx, ew): equal-weighted market index level, 1.0 on the first trading day."""
    m = (dr.where((F.col("prev_close") >= EW_MIN_PRICE) & (F.abs("r") <= EW_MAX_ABS_RET))
         .groupBy("idx").agg(F.mean("r").alias("r"), F.count("*").alias("n")))
    daily = {row.idx: (row.r, row.n) for row in m.collect()}
    n_days = cal.count()
    level, rows = 1.0, []
    for i in range(n_days):
        level *= 1 + (daily[i][0] if i in daily else 0.0)
        rows.append((i, level))
    ns = sorted(v[1] for v in daily.values())
    print(f"ew index: {len(daily):,} of {n_days:,} days with returns; stocks per day median {ns[len(ns) // 2]:,}"
          f" (min {ns[0]:,}, max {ns[-1]:,}); level on last day {level:.4f}")
    return F.broadcast(spark.createDataFrame(rows, "idx int, ew double"))


def market_model(dr, spy_px):
    """(ticker, d0, alpha, beta, mm_n): OLS of daily stock returns on SPY's over idx d0-250..d0-30.
    Rolling sums per ticker, so every (ticker, day) is fitted in one pass."""
    spy_r = (spy_px.withColumn("prev", F.lag("spy").over(Window.orderBy("idx")))
             .select("idx", (F.col("spy") / F.col("prev") - 1).alias("x")))
    d = dr.join(F.broadcast(spy_r), "idx").select("ticker", "idx", F.col("r").alias("y"), "x")
    w = Window.partitionBy("ticker").orderBy("idx").rangeBetween(*MM_WINDOW)
    s = (d.select("ticker", F.col("idx").alias("d0"),
                  F.count("y").over(w).alias("n"), F.sum("x").over(w).alias("sx"), F.sum("y").over(w).alias("sy"),
                  F.sum(F.col("x") * F.col("x")).over(w).alias("sxx"), F.sum(F.col("x") * F.col("y")).over(w).alias("sxy"))
         .where(F.col("n") >= MM_MIN_DAYS))
    beta = (F.col("n") * F.col("sxy") - F.col("sx") * F.col("sy")) / (F.col("n") * F.col("sxx") - F.col("sx") ** 2)
    return (s.withColumn("beta", beta).withColumn("alpha", (F.col("sy") - F.col("beta") * F.col("sx")) / F.col("n"))
            .select("ticker", "d0", "alpha", "beta", F.col("n").alias("mm_n")))


def abnormal_returns(pairs, base, horizons, day0, px, cal, benches):
    """pairs: distinct (ticker, event_date) -> + d0, day0_date and, per horizon k, ret_k plus for each
    benchmark {name: (idx, name) level table}: <name>_ret_k and ar_k (spy) / ar_<name>_k (others)."""
    offs = [base] + horizons
    p = pairs.join(day0, "event_date").where(F.col("d0").isNotNull())
    need = p.select("ticker", "event_date", "d0", F.explode(F.array(*[F.lit(o) for o in offs])).alias("off")) \
            .withColumn("idx", F.col("d0") + F.col("off"))
    got = need.join(px, ["ticker", "idx"], "left")
    for bench in benches.values():
        got = got.join(bench, "idx", "left")
    got = (got.groupBy("ticker", "event_date", "d0")
           .pivot("off", offs).agg(F.first("close").alias("c"), *[F.first(n).alias(n) for n in benches]))
    b = str(base)
    out = got.join(cal.select(F.col("idx").alias("d0"), F.col("date").alias("day0_date")), "d0", "left")
    cols = []
    for k in horizons:
        out = out.withColumn(f"ret_{k}", F.col(f"{k}_c") / F.col(f"{b}_c") - 1)
        cols.append(f"ret_{k}")
        for n in benches:
            if n != "spy" and k not in BENCH_HORIZONS:
                continue
            ar = f"ar_{k}" if n == "spy" else f"ar_{n}_{k}"
            out = (out.withColumn(f"{n}_ret_{k}", F.col(f"{k}_{n}") / F.col(f"{b}_{n}") - 1)
                   .withColumn(ar, F.col(f"ret_{k}") - F.col(f"{n}_ret_{k}")))
            cols += [f"{n}_ret_{k}", ar]
    return out.select("ticker", "event_date", "d0", "day0_date", *cols)


def describe(name, df, cols):
    df = df.cache()
    print(f"\n===== {name}: {df.count():,} rows")
    qs = [0.01, 0.05, 0.25, 0.5, 0.75, 0.95, 0.99]
    for c in cols:
        r = df.agg(F.count(c).alias("n"), F.mean(c).alias("mean"), F.stddev(c).alias("sd"),
                   F.percentile_approx(c, qs, 10000).alias("q")).first()
        print(f"{c}: n={r.n:,} mean={r.mean:.4f} sd={r.sd:.4f} "
              + " ".join(f"p{int(q * 100)}={v:.4f}" for q, v in zip(qs, r.q)))
    return df


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tables", default="events,trades")
    tables = set(ap.parse_args().tables.split(","))

    spark = (SparkSession.builder.appName("insiderwatch-returns")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
             .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")  # typo trans_dates
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    cal, day0, spy_px, px = calendar(spark)
    spy = {"spy": spy_px}

    if "events" in tables:
        ev = (spark.read.parquet(f"{config.HDFS_SILVER}/silver_events").where("has_prices")
              .withColumnRenamed("filing_date", "event_date"))
        pairs = ev.select("ticker", "event_date").distinct()
        ar = abnormal_returns(pairs, EVENT_BASE, EVENT_HORIZONS, day0, px, cal, spy)
        out = ev.join(ar, ["ticker", "event_date"], "left").withColumnRenamed("event_date", "filing_date")
        cutoff = out.agg(F.percentile_approx(F.abs("ar_5"), MATERIAL_PCT, 10000)).first()[0]
        print(f"\nmaterial cutoff |ar_5| >= {cutoff:.4f} (p{int(MATERIAL_PCT * 100)})")
        out = (out.withColumn("material", F.when(F.col("ar_5").isNotNull(), F.abs("ar_5") >= cutoff))
               .withColumn("material_cutoff", F.lit(cutoff))
               .select("cik", "company", "ticker", "form", "filing_date", "day0_date", "accession_number",
                       "items", "item_codes", *[c for k in EVENT_HORIZONS for c in (f"ret_{k}", f"spy_ret_{k}", f"ar_{k}")],
                       "material", "material_cutoff", "year"))
        out = describe("event_returns", out, [f"ar_{k}" for k in EVENT_HORIZONS])
        out.groupBy("material").count().orderBy("material").show()
        out.show(5, truncate=25)
        out.write.mode("overwrite").partitionBy("year").parquet(f"{config.HDFS_GOLD}/event_returns")

    if "trades" in tables:
        t = (spark.read.parquet(f"{config.HDFS_SILVER}/silver_trades")
             .where(F.col("ticker").isNotNull() & ~F.col("price_flag").isin(EXCLUDED_FLAGS))
             .withColumnRenamed("trans_date", "event_date"))
        pairs = t.select("ticker", "event_date").distinct()
        dr = daily_returns(px).cache()
        benches = {"spy": spy_px, "ew": ew_index(spark, dr, cal)}
        ar = abnormal_returns(pairs, TRADE_BASE, TRADE_HORIZONS, day0, px, cal, benches)
        ar = ar.join(market_model(dr, spy_px), ["ticker", "d0"], "left")
        for k in BENCH_HORIZONS:
            ar = ar.withColumn(f"ar_mm_{k}", F.col(f"ret_{k}") - (F.col("alpha") * k + F.col("beta") * F.col(f"spy_ret_{k}")))
        out = (t.join(ar, ["ticker", "event_date"], "left").withColumnRenamed("event_date", "trans_date")
               .select("accession_number", "trans_sk", "ticker", "issuer_cik", "issuer_name", "owner_cik",
                       "owner_name", "owner_role", "trans_code", "trans_date", "day0_date", "shares", "price",
                       "value", "price_flag", "aff_10b5_1",
                       *[c for k in TRADE_HORIZONS for c in (f"ret_{k}", f"spy_ret_{k}", f"ar_{k}")],
                       *[c for k in BENCH_HORIZONS for c in (f"ew_ret_{k}", f"ar_ew_{k}")],
                       "alpha", "beta", "mm_n", *[f"ar_mm_{k}" for k in BENCH_HORIZONS], "quarter"))
        out = describe("trade_returns", out, [f"ar_{k}" for k in TRADE_HORIZONS]
                       + [f"ar_{b}_{k}" for b in ["ew", "mm"] for k in BENCH_HORIZONS] + ["beta"])
        out.groupBy("trans_code").agg(*[F.mean(f"ar_{k}").alias(f"mean_ar_{k}") for k in TRADE_HORIZONS],
                                      *[F.expr(f"percentile_approx(ar_{k}, 0.5)").alias(f"median_ar_{k}") for k in TRADE_HORIZONS]).show()
        out.show(5, truncate=25)
        out.write.mode("overwrite").partitionBy("quarter").parquet(f"{config.HDFS_GOLD}/trade_returns")

    spark.stop()


if __name__ == "__main__":
    main()
