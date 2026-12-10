"""Phase 5f Step 1: second price source for tickers with trades but no Stooq prices.

Input: a CSV (ticker, date, close, volume) fetched on a laptop by scripts/fetch_supplement_prices.py and put on HDFS.
1. Validate each ticker against its own Form 4 trades (a symbol can be reused by another company): on trade dates
   with a close, the trade price must be within 10% of the close, or of a split factor k / 1/k (k = 2..100, the
   silver_trades split rule). Keep a ticker if >= MIN_CHECKED trade dates were checked and >= MIN_MATCH of them
   match, and only for the issuer whose trades it matched. Rows are kept from 400 days before that issuer's first
   trade to 120 days after its last, the span the checks and the return windows need.
   -> silver/silver_prices_supplement (new path)
2. Returns with the same code and conventions as jobs/returns.py (vs SPY):
   -> gold/event_returns_supplement: that issuer's 8-Ks without returns; material uses the existing all-years cutoff
   -> gold/trade_returns_supplement: its no_close trades
3. Rescore: trades of those issuers are re-linked to 8-Ks (alerts.py rule: nearest material 1..30 trading days
   after, else nearest) with the new materiality, and their rule parts and v2 rule_score recomputed. ml_score is
   kept as is (the Isolation Forest of jobs/alerts.py is not saved, so it cannot be re-applied).
   -> gold/alerts_5f: every alerts_v2 row; changed rows have price_fix = true. v2 values kept as *_v2.

  IW_RUN=full spark-submit --master yarn --deploy-mode client --driver-memory 1g --executor-memory 4g \
    --num-executors 4 --py-files config.py,jobs/returns.py,jobs/alerts_v2.py jobs/analysis/phase5f_prices.py \
    --raw /user/sa9880_nyu_edu/iw_phase5f/supplement_raw.csv --out ~/iw_phase5f
"""
import argparse
import json
import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

import config
from alerts_v2 import PARTS, STRONG_ML, STRONG_RULE
from returns import EVENT_BASE, EVENT_HORIZONS, TRADE_BASE, TRADE_HORIZONS, abnormal_returns, calendar

MIN_CHECKED, MIN_MATCH, TOL = 3, 0.6, 0.10
PAD_BEFORE, PAD_AFTER = 400, 120
LINK_DAYS = 30
W_MATERIAL_MATCH, W_MATERIAL_ONLY, W_PROXIMITY = 40, 10, 15


def price_match(ratio):
    """trade price / close is within TOL of 1, or of a split factor k or 1/k (k = 2..100)."""
    k_up, k_dn = F.round(ratio), F.round(1 / ratio)
    return ((F.abs(ratio - 1) <= TOL)
            | ((ratio > 1.5) & k_up.between(2, 100) & (F.abs(ratio / k_up - 1) <= TOL))
            | ((ratio < 0.67) & k_dn.between(2, 100) & (F.abs(ratio * k_dn - 1) <= TOL)))


def validate(raw, nc):
    """raw: ticker, date, close; nc: no_close trades (ticker, issuer_cik, trans_date, price) -> per (ticker, issuer)."""
    chk = (nc.where(F.col("price") > 0).join(raw, (nc.ticker == raw.ticker) & (nc.trans_date == raw.date))
           .select(nc.ticker, "issuer_cik", "trans_date", price_match(F.col("price") / F.col("close")).alias("ok")))
    by = (chk.groupBy("ticker", "issuer_cik", "trans_date").agg(F.max(F.col("ok").cast("int")).alias("ok"))
          .groupBy("ticker", "issuer_cik").agg(F.count("*").alias("checked"), F.avg("ok").alias("match")))
    span = nc.groupBy("ticker", "issuer_cik").agg(F.min("trans_date").alias("first"), F.max("trans_date").alias("last"),
                                                  F.count("*").alias("trades"), F.sum("value").alias("value"))
    return (span.join(by, ["ticker", "issuer_cik"], "left").fillna(0, ["checked"])
            .withColumn("accepted", (F.col("checked") >= MIN_CHECKED) & (F.col("match") >= MIN_MATCH)))


def relink(tr, ev):
    """alerts.py link rule with a given event table (issuer_cik, e_d0, event_* , event_ar_5, event_material)."""
    keys = (tr.select("accession_number", "trans_sk", "issuer_cik", "t_d0").where(F.col("t_d0").isNotNull())
            .withColumn("days_to_event", F.explode(F.sequence(F.lit(1), F.lit(LINK_DAYS))))
            .withColumn("e_d0", F.col("t_d0") + F.col("days_to_event")))
    w = Window.partitionBy("accession_number", "trans_sk").orderBy(
        F.desc(F.coalesce("event_material", F.lit(False))), "days_to_event", "event_accession")
    return (keys.join(ev, ["issuer_cik", "e_d0"]).withColumn("rn", F.row_number().over(w)).where("rn = 1")
            .drop("rn", "issuer_cik", "e_d0", "t_d0"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", required=True)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)
    spark = (SparkSession.builder.appName("insiderwatch-phase5f-prices")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
             .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    res = {}
    S, G = config.HDFS_SILVER, config.HDFS_GOLD

    # 1. validate and store
    raw = (spark.read.csv(args.raw, header=True, schema="ticker string, date date, close double, volume double")
           .where(F.col("close") > 0))
    stooq = spark.read.parquet(f"{S}/silver_prices").select("ticker").distinct()
    raw = raw.join(stooq, "ticker", "left_anti").cache()
    a = spark.read.parquet(f"{G}/alerts_v2")
    nc = a.where(F.col("price_flag") == "no_close").select("ticker", "issuer_cik", "trans_date", "price", "value")
    v = validate(raw, nc).cache()
    vp = v.where(F.col("checked") > 0).orderBy(F.desc("value")).toPandas()
    vp.to_csv(os.path.join(args.out, "supplement_validation.csv"), index=False)
    acc = v.where("accepted")
    res["tickers_downloaded"] = raw.select("ticker").distinct().count()
    res["tickers_checked"] = int((vp.checked > 0).sum())
    res["tickers_accepted"] = acc.count()
    res["tickers_rejected"] = res["tickers_checked"] - res["tickers_accepted"]
    print(json.dumps(res))
    print(vp.head(40).to_string())
    sup = (raw.join(acc.select("ticker", "issuer_cik", "first", "last"), "ticker")
           .where(F.col("date").between(F.date_sub("first", PAD_BEFORE), F.date_add("last", PAD_AFTER)))
           .select("ticker", "date", "close", "volume", F.lit("yahoo").alias("source"), "issuer_cik",
                   F.year("date").alias("year")))
    sup.write.mode("overwrite").partitionBy("year").parquet(f"{S}/silver_prices_supplement")
    sup = spark.read.parquet(f"{S}/silver_prices_supplement").cache()
    res["supplement_rows"] = sup.count()

    # 2. returns (same functions as jobs/returns.py)
    cal, day0, spy_px, _ = calendar(spark)
    px = sup.join(F.broadcast(cal), "date").select("ticker", "idx", "close")
    tick = sup.select("ticker", "issuer_cik").distinct()
    er_old = spark.read.parquet(f"{G}/event_returns")
    cutoff = er_old.select("material_cutoff").first()[0]
    ev = (spark.read.parquet(f"{S}/silver_events").drop("ticker")
          .join(tick.withColumnRenamed("issuer_cik", "cik"), "cik")
          .join(er_old.select("cik", "accession_number"), ["cik", "accession_number"], "left_anti")
          .withColumnRenamed("filing_date", "event_date"))
    ar = abnormal_returns(ev.select("ticker", "event_date").distinct(), EVENT_BASE, EVENT_HORIZONS, day0, px, cal, {"spy": spy_px})
    er_new = (ev.join(ar, ["ticker", "event_date"], "left").withColumnRenamed("event_date", "filing_date")
              .withColumn("material", F.when(F.col("ar_5").isNotNull(), F.abs("ar_5") >= cutoff))
              .withColumn("material_cutoff", F.lit(cutoff))
              .select("cik", "company", "ticker", "form", "filing_date", "day0_date", "accession_number", "items",
                      *[c for k in EVENT_HORIZONS for c in (f"ret_{k}", f"spy_ret_{k}", f"ar_{k}")],
                      "material", "material_cutoff", "year"))
    er_new.write.mode("overwrite").partitionBy("year").parquet(f"{G}/event_returns_supplement")
    er_new = spark.read.parquet(f"{G}/event_returns_supplement").cache()
    res["events_supplement"] = er_new.count()
    res["events_supplement_with_ar5"] = er_new.where(F.col("ar_5").isNotNull()).count()
    res["events_supplement_material"] = er_new.where("material").count()

    t = (a.where(F.col("price_flag") == "no_close").join(tick, ["ticker", "issuer_cik"])
         .select("accession_number", "trans_sk", "ticker", "issuer_cik", F.col("trans_date").alias("event_date")))
    tar = abnormal_returns(t.select("ticker", "event_date").distinct(), TRADE_BASE, TRADE_HORIZONS, day0, px, cal, {"spy": spy_px})
    tr_new = (t.join(tar, ["ticker", "event_date"], "left").withColumnRenamed("event_date", "trans_date")
              .select("accession_number", "trans_sk", "ticker", "issuer_cik", "trans_date", "day0_date",
                      *[c for k in TRADE_HORIZONS for c in (f"ret_{k}", f"spy_ret_{k}", f"ar_{k}")]))
    tr_new.write.mode("overwrite").parquet(f"{G}/trade_returns_supplement")
    tr_new = spark.read.parquet(f"{G}/trade_returns_supplement").cache()
    res["no_close_trades_total"] = nc.count()
    res["trades_supplement"] = tr_new.count()
    res["trades_gain_ar5"] = tr_new.where(F.col("ar_5").isNotNull()).count()
    res["trades_gain_ar20"] = tr_new.where(F.col("ar_20").isNotNull()).count()
    print(json.dumps(res))

    # 3. rescore trades of the supplemented issuers
    bounds = a.agg(*[F.min(c).alias(f"{c}_lo") for c in ("ar_5", "ar_20", "ar_60", "event_ar_5")],
                   *[F.max(c).alias(f"{c}_hi") for c in ("ar_5", "ar_20", "ar_60", "event_ar_5")]).first().asDict()
    win = lambda c, name: F.least(F.greatest(c, F.lit(bounds[f"{name}_lo"])), F.lit(bounds[f"{name}_hi"]))
    issuers = tick.select("issuer_cik").distinct()
    evs = (spark.read.parquet(f"{S}/silver_events").join(issuers.withColumnRenamed("issuer_cik", "cik"), "cik")
           .select("cik", "accession_number", "form", "filing_date", "items")
           .join(er_old.select("cik", "accession_number", "ar_5", "material")
                 .unionByName(er_new.select("cik", "accession_number", "ar_5", "material")), ["cik", "accession_number"], "left")
           .join(day0.withColumnRenamed("event_date", "filing_date"), "filing_date").where(F.col("d0").isNotNull())
           .select(F.col("cik").alias("issuer_cik"), F.col("d0").alias("e_d0"),
                   F.col("accession_number").alias("event_accession"), F.col("form").alias("event_form"),
                   F.col("filing_date").alias("event_filing_date"), F.col("items").alias("event_items"),
                   win(F.col("ar_5"), "event_ar_5").alias("event_ar_5"), F.col("material").alias("event_material")))
    ev_cols = ["days_to_event", "event_accession", "event_form", "event_filing_date", "event_items", "event_ar_5",
               "event_material"]
    w_unknown = a.select("unknown_event_weight").first()[0]
    aff = (a.join(issuers, "issuer_cik", "left_semi")
           .join(day0.withColumnRenamed("event_date", "trans_date").withColumnRenamed("d0", "t_d0"), "trans_date", "left"))
    keep = [c for c in a.columns]
    old = aff.select("accession_number", "trans_sk", *[F.col(c).alias(f"{c}_v2") for c in
                                                       ev_cols + ["direction_match", "rs_event", "rs_proximity",
                                                                  "materiality_unknown", "rule_score", "strong_alert",
                                                                  "ar_5", "ar_20", "ar_60"]])
    new = (aff.drop(*ev_cols).join(relink(aff, evs), ["accession_number", "trans_sk"], "left")
           .join(tr_new.select("accession_number", "trans_sk", *[F.col(f"ar_{k}").alias(f"s_ar_{k}") for k in TRADE_HORIZONS]),
                 ["accession_number", "trans_sk"], "left"))
    for k in TRADE_HORIZONS:
        new = new.withColumn(f"ar_{k}", F.coalesce(F.col(f"ar_{k}"), win(F.col(f"s_ar_{k}"), f"ar_{k}"))).drop(f"s_ar_{k}")
    material = F.coalesce("event_material", F.lit(False))
    dm = F.coalesce(((F.col("trans_code") == "P") & (F.col("event_ar_5") > 0))
                    | ((F.col("trans_code") == "S") & (F.col("event_ar_5") < 0)), F.lit(False))
    new = (new.withColumn("direction_match", dm)
           .withColumn("materiality_unknown", F.col("days_to_event").isNotNull() & F.col("event_material").isNull())
           .withColumn("rs_event", F.when(F.col("materiality_unknown"), F.lit(w_unknown))
                       .when(material & F.col("direction_match"), F.lit(float(W_MATERIAL_MATCH)))
                       .when(material, F.lit(float(W_MATERIAL_ONLY))).otherwise(F.lit(0.0)))
           .withColumn("rs_proximity", F.when(F.col("days_to_event").isNotNull(),
                       W_PROXIMITY * (LINK_DAYS + 1 - F.col("days_to_event")) / LINK_DAYS).otherwise(0.0)))
    total = sum(F.coalesce(F.col(c).cast("double"), F.lit(0.0)) for c in PARTS)
    new = (new.withColumn("rule_score", F.round(F.least(F.lit(100.0), F.greatest(F.lit(0.0), total)), 2))
           .withColumn("strong_alert", F.coalesce((F.col("rule_score") >= STRONG_RULE) & (F.col("ml_score") >= STRONG_ML),
                                                  F.lit(False)))
           .select(*keep).join(old, ["accession_number", "trans_sk"]))
    changed = ~(F.col("rule_score").eqNullSafe(F.col("rule_score_v2")) & F.col("ar_5").eqNullSafe(F.col("ar_5_v2"))
                & F.col("event_accession").eqNullSafe(F.col("event_accession_v2")))
    new = new.withColumn("price_fix", changed)
    rest = a.join(issuers, "issuer_cik", "left_anti")
    for c in old.columns[2:]:
        rest = rest.withColumn(c, F.col(c[:-3]))
    out = rest.withColumn("price_fix", F.lit(False)).unionByName(new)
    out.write.mode("overwrite").partitionBy("quarter").parquet(f"{G}/alerts_5f")
    o = spark.read.parquet(f"{G}/alerts_5f").cache()
    res["alerts_5f_rows"] = o.count()
    res["alerts_v2_rows"] = a.count()
    res["price_fix_trades"] = o.where("price_fix").count()
    res["strong_v2"] = o.where("strong_alert_v2").count()
    res["strong_5f"] = o.where("strong_alert").count()
    res["strong_new"] = o.where(F.col("strong_alert") & ~F.col("strong_alert_v2")).count()
    res["strong_removed"] = o.where(~F.col("strong_alert") & F.col("strong_alert_v2")).count()
    res["materiality_unknown_v2"] = o.where("materiality_unknown_v2").count()
    res["materiality_unknown_5f"] = o.where("materiality_unknown").count()
    res["rule70_new"] = o.where((F.col("rule_score") >= 70) & ~(F.col("rule_score_v2") >= 70)).count()
    print(json.dumps(res, indent=1))
    with open(os.path.join(args.out, "prices.json"), "w") as fh:
        json.dump(res, fh, indent=1, default=str)
    spark.stop()


if __name__ == "__main__":
    main()
