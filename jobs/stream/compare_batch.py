"""Task D check: compare the live scores from consumer.py (<run>/stream/alerts) with the batch gold/alerts_v2 scores
for the same trades, and write the result table into runs/phase8_kafka.md (between the RESULTS markers).

Final live score per trade = the filing-time watch_score, updated by the 8-K the batch would pick from those that
arrived (nearest material one, else nearest; ties to the lower accession), so both use the same linking rule.

  IW_RUN=full spark-submit --master yarn --deploy-mode client --driver-memory 1g --py-files config.py \
    jobs/stream/compare_batch.py --md runs/phase8_kafka.md
"""
import argparse
import re

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

import config

KEY = ["accession_number", "trans_sk"]
PARTS = ["rs_size", "rs_role", "rs_history", "rs_10b5_1", "rs_young_plan", "rs_event", "rs_proximity"]


def pct(a, b):
    return f"{a / b:.1%}" if b else "–"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--stream", default=f"{config.HDFS_RUN}/stream/alerts")
    ap.add_argument("--md", default="", help="markdown file whose RESULTS block is replaced")
    ap.add_argument("--alert-threshold", type=float, default=70.0)
    a = ap.parse_args()
    spark = (SparkSession.builder.appName("insiderwatch-stream-compare")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    s = spark.read.parquet(a.stream)
    filing = s.where("update_type = 'filing'").dropDuplicates(KEY)
    w = Window.partitionBy(*KEY).orderBy(F.desc(F.coalesce("event_material", F.lit(False))), "days_to_event",
                                         "event_accession")
    upd = (s.where("update_type = '8k'").withColumn("rn", F.row_number().over(w)).where("rn = 1")
           .select(*KEY, *[F.col(c).alias(f"u_{c}") for c in ["score", "rs_event", "rs_proximity", "days_to_event",
                                                              "event_accession", "e_filing_date"]]))
    live = (filing.join(upd, KEY, "left")
            .withColumn("live_score", F.coalesce("u_score", "watch_score"))
            .withColumn("live_rs_event", F.coalesce("u_rs_event", F.lit(0.0)))
            .withColumn("live_rs_proximity", F.coalesce("u_rs_proximity", F.lit(0.0))))
    b = spark.read.parquet(f"{config.HDFS_GOLD}/alerts_v2").select(
        *KEY, *[F.col(c).alias(f"b_{c}") for c in PARTS + ["rule_score", "strong_alert", "event_accession", "ml_score"]])
    j = live.join(b, KEY, "inner").cache()

    n_live, n = filing.count(), j.count()
    diff = F.abs(F.col("live_score") - F.col("b_rule_score"))
    same = j.where(diff < 0.5).count()
    filing_same = j.where(F.abs(F.col("watch_score") - (F.col("b_rule_score") - F.coalesce("b_rs_event", F.lit(0.0))
                                                        - F.coalesce("b_rs_proximity", F.lit(0.0)))) < 0.5).count()
    part_diff = {p: j.where(F.abs(F.coalesce(F.col(p if p not in ("rs_event", "rs_proximity") else f"live_{p}"), F.lit(0.0))
                                  - F.coalesce(F.col(f"b_{p}"), F.lit(0.0))) >= 0.5).count() for p in PARTS}
    same_event = j.where(F.coalesce(F.col("u_event_accession"), F.lit("-")) == F.coalesce(F.col("b_event_accession"), F.lit("-"))).count()
    mad = j.agg(F.avg(diff)).first()[0] or 0.0
    live_alerts = j.where(F.col("live_score") >= a.alert_threshold).count()
    batch_alerts = j.where(F.col("b_rule_score") >= a.alert_threshold).count()
    both = j.where((F.col("live_score") >= a.alert_threshold) & (F.col("b_rule_score") >= a.alert_threshold)).count()
    strong = j.where("b_strong_alert").count()
    strong_caught = j.where(F.col("b_strong_alert") & (F.col("live_score") >= a.alert_threshold)).count()
    watch_at_filing = j.where(F.col("watch_score") >= 35).count()
    lag = (j.where(F.col("u_e_filing_date").isNotNull())
           .select(F.datediff("u_e_filing_date", "filing_date").alias("d"))
           .agg(F.percentile_approx("d", 0.5).alias("med"), F.count("*").alias("n")).first())
    by_type = s.groupBy("update_type").count().collect()

    rows = [
        ("Trades streamed (filing rows)", f"{n_live:,}"),
        ("… also in batch `alerts_v2` (compared)", f"{n:,}"),
        ("Stream rows by type", ", ".join(f"{r.update_type} {r['count']:,}" for r in by_type)),
        ("Final live score = batch rule_score (±0.5)", f"{same:,} ({pct(same, n)})"),
        ("Filing-time parts = batch parts without the 8-K (±0.5)", f"{filing_same:,} ({pct(filing_same, n)})"),
        ("Same linked 8-K as batch (or none in both)", f"{same_event:,} ({pct(same_event, n)})"),
        ("Mean absolute score difference", f"{mad:.2f} points"),
        (f"Live alerts (score ≥ {a.alert_threshold:g}) / batch rule_score ≥ {a.alert_threshold:g} / both",
         f"{live_alerts:,} / {batch_alerts:,} / {both:,}"),
        ("Batch strong alerts in this month / reached the live alert line", f"{strong:,} / {strong_caught:,}"),
        ("Trades with watch_score ≥ 35 at filing", f"{watch_at_filing:,} ({pct(watch_at_filing, n)})"),
        ("Median days from trade filing to its 8-K update", f"{lag.med} (n = {lag.n:,})" if lag.n else "–"),
    ] + [(f"Trades where `{p}` differs", f"{v:,} ({pct(v, n)})") for p, v in part_diff.items()]
    table = "| Check | Value |\n|---|---:|\n" + "\n".join(f"| {k} | {v} |" for k, v in rows)
    print(table)
    print("\nlargest differences:")
    (j.withColumn("diff", F.col("live_score") - F.col("b_rule_score")).orderBy(F.desc(F.abs(F.col("diff"))))
     .select("ticker", "owner_name", "trans_code", "trans_date", "value", "watch_score", "live_score", "b_rule_score",
             "rs_size", "b_rs_size", "live_rs_event", "b_rs_event", "u_event_accession", "b_event_accession")
     .show(15, truncate=22))

    if a.md:
        with open(a.md) as f:
            md = f.read()
        block = f"<!-- RESULTS:START -->\n{table}\n<!-- RESULTS:END -->"
        md = re.sub(r"<!-- RESULTS:START -->.*?<!-- RESULTS:END -->", lambda _: block, md, flags=re.S)
        with open(a.md, "w") as f:
            f.write(md)
        print(f"updated {a.md}")
    spark.stop()


if __name__ == "__main__":
    main()
