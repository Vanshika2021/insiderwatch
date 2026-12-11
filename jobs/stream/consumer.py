"""Task D, consumer: Spark Structured Streaming over the replayed trades and 8-Ks, with a live "watch score".

Two streaming queries:

1. filing   iw-trades-<netid> -> stream-static joins with the lookups below -> watch_score from the parts of
            rule_score that are known on the filing date. One row per trade, as soon as it is filed.
2. 8k       iw-trades ⋈ iw-events (stream-stream inner join, same issuer, 8-K filed 1..30 trading days after the
            trade, with watermarks so state is dropped) -> the event parts are added and the score is updated.
            One row per (trade, 8-K) pair, when the 8-K's 5-day move becomes known.

Static lookups (all known before the replayed month, so nothing comes from the future):
  routine labels (routine/: owner_cik, year)         -> rs_history
  gold/plan_flags + gold/plan_age (trade key)        -> plan, plan_age_days -> young plan / 10b5-1 discount
  insider history: median $ value of the insider's trades before the month (silver_trades) -> rs_size
  SPY trading calendar (silver_prices)               -> trading-day index for "1..30 trading days" and proximity

Weights are the gold/alerts_v2 ones (SCHEMA.md): role 15/10/5/0, history +15/0/-10, size 0..15, 10b5-1 -15 unless
the plan is young, young plan +5; at the 8-K: material + right direction 40, material opposite 10, materiality
unknown 2.88, proximity 15 * (31 - days) / 30.

Output: console lines (WATCH when a trade is filed with watch_score >= --watch-threshold, ALERT when an 8-K lifts a
trade to >= --alert-threshold) and Parquet rows (every scored trade and update) appended to
<run>/stream/alerts/update_type=filing|8k/ (read <run>/stream/alerts to get both). Checkpoints in <run>/stream/_checkpoints/.

  IW_RUN=full spark-submit --master yarn --deploy-mode client --driver-memory 1g --executor-memory 2g \
    --num-executors 2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
    --py-files config.py jobs/stream/consumer.py --netid <netid> --month 2025-03
"""
import argparse
from datetime import datetime, timedelta

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

import config

LINK_DAYS = 30
W_MATERIAL_MATCH, W_MATERIAL_ONLY, W_PROXIMITY, W_SIZE, SIZE_FULL_LOG2 = 40, 10, 15, 15, 4
W_ROLE = {"officer": 15, "director": 10, "10% owner": 5}
W_HISTORY = {"opportunistic": 15, "insufficient_history": 0, "routine": -10}
W_10B5_1, W_YOUNG, YOUNG_DAYS = -15, 5.0, 90
W_UNKNOWN_EVENT = 2.88       # alerts_v2 unknown_event_weight (mean rs_event of linked trades with known materiality)
PLAN_LOOKBACK = 400   # days: Form 4s are due in 2 business days, but late filings exist
FILING_PARTS = ["rs_size", "rs_role", "rs_history", "rs_10b5_1", "rs_young_plan"]

TRADE_SCHEMA = T.StructType([T.StructField(n, t) for n, t in [
    ("accession_number", T.StringType()), ("trans_sk", T.LongType()), ("filing_date", T.StringType()),
    ("trans_date", T.StringType()), ("issuer_cik", T.LongType()), ("issuer_name", T.StringType()),
    ("ticker", T.StringType()), ("owner_cik", T.LongType()), ("owner_name", T.StringType()),
    ("owner_title", T.StringType()), ("owner_role", T.StringType()), ("trans_code", T.StringType()),
    ("shares", T.DoubleType()), ("price", T.DoubleType()), ("value", T.DoubleType()),
    ("shares_owned_after", T.DoubleType()), ("aff_10b5_1", T.BooleanType()), ("price_flag", T.StringType()),
    ("sim_ts", T.StringType())]])
EVENT_SCHEMA = T.StructType([T.StructField(n, t) for n, t in [
    ("cik", T.LongType()), ("company", T.StringType()), ("ticker", T.StringType()), ("form", T.StringType()),
    ("filing_date", T.StringType()), ("accession_number", T.StringType()), ("items", T.StringType()),
    ("ar_5", T.DoubleType()), ("material", T.BooleanType()), ("known_date", T.StringType()),
    ("sim_ts", T.StringType())]])


def mapping(d):
    return F.create_map(*[x for k, v in d.items() for x in (F.lit(k), F.lit(v))])


def lookups(spark, month_start):
    """Static tables, all restricted to what was known before the replayed month."""
    p = spark.read.parquet(f"{config.HDFS_SILVER}/silver_prices").where("ticker = 'SPY'").select("date")
    cal = p.select("date", (F.row_number().over(Window.orderBy("date")) - 1).alias("idx"))
    b = cal.agg(F.min("date").alias("lo"), F.max("date").alias("hi"))
    days = b.select(F.explode(F.sequence("lo", "hi")).alias("d"))
    w = Window.orderBy("d").rowsBetween(0, Window.unboundedFollowing)
    day0 = F.broadcast(days.join(cal, days.d == cal.date, "left")
                       .select("d", F.first("idx", ignorenulls=True).over(w).alias("d0")).cache())
    labels = F.broadcast(spark.read.option("sep", "\t").csv(config.HDFS_ROUTINE).toDF("owner_cik", "year", "label", "months")
                         .select(F.col("owner_cik").cast("long"), F.col("year").cast("int"), "label").cache())
    # Only the plan flags of trades that can be filed in the replayed month (trade date up to PLAN_LOOKBACK days before
    # it). The full table (1.25M rows) re-broadcast every micro-batch thrashes a 1 GB driver.
    lo, hi = month_start - timedelta(days=PLAN_LOOKBACK), month_start + timedelta(days=40)
    plan = F.broadcast(
        spark.read.parquet(f"{config.HDFS_GOLD}/plan_flags").where(F.col("trans_date").between(F.lit(lo), F.lit(hi)))
        .select("accession_number", "trans_sk", "plan_text")
        .join(spark.read.parquet(f"{config.HDFS_GOLD}/plan_age").select("accession_number", "trans_sk", "plan_age_days"),
              ["accession_number", "trans_sk"], "left").cache())
    hist = F.broadcast(
        spark.read.parquet(f"{config.HDFS_SILVER}/silver_trades")
        .where((F.col("trans_date") < F.lit(month_start)) & ~F.col("price_flag").isin("price_outlier", "value_outlier"))
        .groupBy("owner_cik").agg(F.percentile_approx("value", 0.5, 10000).alias("insider_median_value"),
                                  F.count("*").alias("insider_prior_trades")).cache())
    return day0, labels, plan, hist


def read_stream(spark, a, kind, schema):
    if a.source == "kafka":
        raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", a.bootstrap)
               .option("subscribe", f"iw-{kind}-{a.netid}").option("startingOffsets", a.starting_offsets)
               .option("failOnDataLoss", "false").load()
               .select(F.from_json(F.col("value").cast("string"), schema).alias("m"),
                       F.col("timestamp").alias("kafka_ts")).select("m.*", "kafka_ts"))
    else:  # files:<dir> written by producer.py --sink files:<dir>
        raw = (spark.readStream.schema(schema).option("maxFilesPerTrigger", 50)
               .json(f"{a.source.split(':', 1)[1]}/iw-{kind}-{a.netid}").withColumn("kafka_ts", F.current_timestamp()))
    return raw


def score_trades(trades, day0, labels, plan, hist):
    t = (trades.withColumn("filing_date", F.to_date("filing_date")).withColumn("trans_date", F.to_date("trans_date"))
         .withColumn("event_ts", F.col("filing_date").cast("timestamp"))
         .join(day0.select(F.col("d").alias("trans_date"), F.col("d0").alias("t_d0")), "trans_date", "left")
         .withColumn("year", F.year("trans_date"))
         .join(labels, ["owner_cik", "year"], "left").fillna("insufficient_history", ["label"])
         .join(plan, ["accession_number", "trans_sk"], "left")
         .join(hist, "owner_cik", "left"))
    plan_flag = F.coalesce("aff_10b5_1", F.lit(False)) | F.coalesce("plan_text", F.lit(False))
    young = plan_flag & F.coalesce(F.col("plan_age_days") < YOUNG_DAYS, F.lit(False))
    vvm = F.when(F.col("insider_median_value") > 0, F.col("value") / F.col("insider_median_value"))
    t = (t.withColumn("plan", plan_flag).withColumn("young_plan", young).withColumn("value_vs_median", vvm)
         .withColumn("rs_size", F.coalesce(W_SIZE * F.least(F.lit(1.0), F.greatest(F.lit(0.0),
                     F.log2("value_vs_median") / SIZE_FULL_LOG2)), F.lit(0.0)))
         .withColumn("rs_role", F.coalesce(F.element_at(mapping(W_ROLE), F.col("owner_role")), F.lit(0)).cast("double"))
         .withColumn("rs_history", F.coalesce(F.element_at(mapping(W_HISTORY), F.col("label")), F.lit(0)).cast("double"))
         .withColumn("rs_10b5_1", F.when(F.coalesce("aff_10b5_1", F.lit(False)) & ~F.col("young_plan"),
                                         F.lit(float(W_10B5_1))).otherwise(0.0))
         .withColumn("rs_young_plan", F.when(F.col("young_plan"), F.lit(W_YOUNG)).otherwise(0.0))
         .withColumn("filing_delay_days", F.datediff("filing_date", "trans_date")))
    total = sum(F.col(c) for c in FILING_PARTS)
    return t.withColumn("watch_score", F.round(F.least(F.lit(100.0), F.greatest(F.lit(0.0), total)), 2))


def score_events(events, day0):
    return (events.withColumn("e_filing_date", F.to_date("filing_date")).withColumn("known_date", F.to_date("known_date"))
            .withColumn("e_event_ts", F.col("known_date").cast("timestamp"))
            .join(day0.select(F.col("d").alias("e_filing_date"), F.col("d0").alias("e_d0")), "e_filing_date", "left")
            .select(F.col("cik").alias("e_cik"), "e_filing_date", "e_d0", "e_event_ts",
                    F.col("accession_number").alias("event_accession"), F.col("form").alias("event_form"),
                    F.col("items").alias("event_items"), F.col("ar_5").alias("event_ar_5"),
                    F.col("material").alias("event_material"), F.col("sim_ts").alias("event_sim_ts")))


OUT_COLS = ["update_type", "accession_number", "trans_sk", "ticker", "issuer_cik", "issuer_name", "owner_cik",
            "owner_name", "owner_role", "trans_code", "trans_date", "filing_date", "value", "label", "plan",
            "plan_age_days", "young_plan", "insider_median_value", "value_vs_median", "rs_size", "rs_role",
            "rs_history", "rs_10b5_1", "rs_young_plan", "watch_score", "days_to_event", "event_accession",
            "event_form", "e_filing_date", "event_items", "event_ar_5", "event_material", "direction_match",
            "rs_event", "rs_proximity", "score", "alert", "sim_ts", "processed_ts"]


def link(t, e):
    """Stream-stream join: same issuer, 8-K filed 1..30 trading days after the trade; the time-range condition on the
    watermarked columns lets Spark drop trades from state once no 8-K can still match them."""
    j = t.withWatermark("event_ts", "60 days").join(
        e.withWatermark("e_event_ts", "10 days"),
        F.expr(f"""issuer_cik = e_cik AND e_d0 BETWEEN t_d0 + 1 AND t_d0 + {LINK_DAYS}
                   AND e_event_ts >= event_ts AND e_event_ts <= event_ts + interval 60 days"""))
    material = F.coalesce("event_material", F.lit(False))
    dm = ((F.col("trans_code") == "P") & (F.col("event_ar_5") > 0)) | ((F.col("trans_code") == "S") & (F.col("event_ar_5") < 0))
    j = (j.withColumn("days_to_event", (F.col("e_d0") - F.col("t_d0")).cast("int"))
         .withColumn("direction_match", F.coalesce(dm, F.lit(False)))
         .withColumn("rs_event", F.when(F.col("event_material").isNull(), F.lit(W_UNKNOWN_EVENT))
                     .when(material & F.col("direction_match"), F.lit(float(W_MATERIAL_MATCH)))
                     .when(material, F.lit(float(W_MATERIAL_ONLY))).otherwise(0.0))
         .withColumn("rs_proximity", W_PROXIMITY * (LINK_DAYS + 1 - F.col("days_to_event")) / LINK_DAYS))
    total = sum(F.col(c) for c in FILING_PARTS + ["rs_event", "rs_proximity"])
    return (j.withColumn("score", F.round(F.least(F.lit(100.0), F.greatest(F.lit(0.0), total)), 2))
            .withColumn("update_type", F.lit("8k")).withColumn("sim_ts", F.col("event_sim_ts")))


# types for the 8-K columns, which filing-only rows lack (Parquet cannot store untyped nulls)
NULL_TYPES = {"days_to_event": "int", "event_accession": "string", "event_form": "string", "e_filing_date": "date",
              "event_items": "string", "event_ar_5": "double", "event_material": "boolean",
              "direction_match": "boolean", "rs_event": "double", "rs_proximity": "double"}

ANSI = {"WATCH": "\033[33m", "ALERT": "\033[1;31m", "end": "\033[0m"}


def fmt_money(v):
    return f"${v / 1e6:,.1f}M" if v >= 1e6 else f"${v / 1e3:,.0f}k"


def printer(kind, threshold, limit, color):
    def show(rows):
        for r in rows[:limit]:
            verb = "bought" if r.trans_code == "P" else "sold"
            plan = (f", 10b5-1 plan {int(r.plan_age_days)}d old" if r.plan and r.plan_age_days is not None
                    else ", 10b5-1 plan" if r.plan else "")
            head = f"[{r.filing_date}] {kind:5s} {r.score:5.1f}"
            who = f"{(r.ticker or '?'):6s} {r.owner_name[:28]:28s} ({r.owner_role}) {verb} {fmt_money(r.value or 0)}{plan}"
            if kind == "ALERT":
                mv = "move unknown (no prices)" if r.event_ar_5 is None else f"5-day move {r.event_ar_5:+.1%}"
                side = "right side" if r.direction_match else "wrong side"
                who += (f"\n{'':22s}↳ 8-K {r.e_filing_date} items {r.event_items}, {r.days_to_event} trading days later, "
                        f"{mv}{' (material)' if r.event_material else ''}, {side}; watch {r.watch_score:.0f} → {r.score:.0f}")
            print(f"{ANSI[kind] if color else ''}{head}  {who}{ANSI['end'] if color else ''}", flush=True)
        if len(rows) > limit:
            print(f"  … and {len(rows) - limit} more {kind} lines", flush=True)
    return show


def sink(out_path, kind, threshold, limit, color):
    show = printer(kind, threshold, limit, color)

    def write(df, batch_id):
        df = df.withColumn("processed_ts", F.current_timestamp()).withColumn("alert", F.col("score") >= threshold)
        for c in OUT_COLS:
            if c not in df.columns:
                df = df.withColumn(c, F.lit(None).cast(NULL_TYPES.get(c, "string")))
        df = df.select(*OUT_COLS).cache()
        n = df.count()
        if n == 0:
            return
        # each query appends to its own partition folder (two writers on one folder clash on _temporary)
        df.drop("update_type").write.mode("append").parquet(f"{out_path}/update_type={'filing' if kind == 'WATCH' else '8k'}")
        hits = df.where("alert").orderBy(F.desc("score")).collect()
        print(f"-- batch {batch_id} ({kind.lower()}): {n} rows, {len(hits)} >= {threshold:g}", flush=True)
        show(hits)
        df.unpersist()
    return write


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--netid", required=True)
    ap.add_argument("--month", default="2025-03", help="month being replayed: history lookups stop before it")
    ap.add_argument("--source", default="kafka", help="kafka | files:<dir> (local test with producer --sink files:)")
    ap.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP)
    ap.add_argument("--starting-offsets", default="earliest", help="earliest replays the whole topic; latest = live only")
    ap.add_argument("--watch-threshold", type=float, default=35.0)
    ap.add_argument("--alert-threshold", type=float, default=70.0)
    ap.add_argument("--trigger-seconds", type=int, default=2)
    ap.add_argument("--out", default=f"{config.HDFS_RUN}/stream")
    ap.add_argument("--reset", action="store_true", help="delete this run's stream/alerts and checkpoints first")
    ap.add_argument("--no-color", action="store_true")
    ap.add_argument("--timeout", type=int, default=0, help="stop after N seconds (0 = run until Ctrl-C)")
    a = ap.parse_args()

    spark = (SparkSession.builder.appName("insiderwatch-kafka-consumer")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.streaming.statefulOperator.checkCorrectness.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    if a.reset:
        jvm = spark._jvm
        fs = jvm.org.apache.hadoop.fs.Path(a.out).getFileSystem(spark._jsc.hadoopConfiguration())
        for sub in ["alerts", "_checkpoints"]:
            fs.delete(jvm.org.apache.hadoop.fs.Path(f"{a.out}/{sub}"), True)

    month_start = datetime.strptime(a.month, "%Y-%m").date()
    day0, labels, plan, hist = lookups(spark, month_start)
    print(f"lookups ready: {labels.count():,} routine labels, {plan.count():,} plan-flagged trades, "
          f"{hist.count():,} insiders with history before {month_start}", flush=True)

    trades = score_trades(read_stream(spark, a, "trades", TRADE_SCHEMA), day0, labels, plan, hist)
    events = score_events(read_stream(spark, a, "events", EVENT_SCHEMA), day0)
    filing = (trades.withColumn("update_type", F.lit("filing")).withColumn("score", F.col("watch_score"))
              .withColumn("e_filing_date", F.lit(None).cast("date")))
    color = not a.no_color
    trig = f"{a.trigger_seconds} seconds"
    q1 = (filing.writeStream.queryName("iw_filing").trigger(processingTime=trig)
          .option("checkpointLocation", f"{a.out}/_checkpoints/filing")
          .foreachBatch(sink(f"{a.out}/alerts", "WATCH", a.watch_threshold, 15, color)).start())
    q2 = (link(trades, events).writeStream.queryName("iw_8k").trigger(processingTime=trig)
          .option("checkpointLocation", f"{a.out}/_checkpoints/8k")
          .foreachBatch(sink(f"{a.out}/alerts", "ALERT", a.alert_threshold, 15, color)).start())
    print(f"streaming from {a.source} (iw-trades-{a.netid}, iw-events-{a.netid}); writing {a.out}/alerts. Ctrl-C to stop.",
          flush=True)
    try:
        if a.timeout:
            q1.awaitTermination(a.timeout)
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        pass
    finally:
        for q in (q1, q2):
            q.stop()
        spark.stop()


if __name__ == "__main__":
    main()
