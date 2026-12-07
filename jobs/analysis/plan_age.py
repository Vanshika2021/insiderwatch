"""Phase 5e Step 1: 10b5-1 plan adoption date and plan age per plan trade -> gold/plan_age (new path).

Text: the plan footnotes referenced by each trade and the filing's REMARKS (plan_flags.plan_texts). Every date
in the text is found (formats: "May 10, 2022", "10 May 2022", "05/10/2022", "5/10/22", "2022-05-10") and
classified by the last keyword in the 100 characters before it (back to the previous date):
  adopted   adopt, entered (into), establish, execut, dated, put in place, implement, sign, start, commenc
  modified  amend, modif
  other     terminat, expir, until, through, ending, end on, cancel -> dropped (as are dates with no keyword)
plan_adopt_date = the latest adopted/modified date on or before trans_date (so an amendment wins over the
original adoption), plan_age_days = trans_date - plan_adopt_date. Rows: plan_text trades only.

  IW_RUN=full spark-submit --master yarn --deploy-mode client --driver-memory 1g --executor-memory 4g \
    --num-executors 4 --py-files config.py,jobs/ingest_clean.py,jobs/tickers.py,jobs/analysis/plan_flags.py \
    jobs/analysis/plan_age.py
"""
import datetime as dt
import re

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, DateType, StringType, StructField, StructType

import config
from plan_flags import plan_texts

MONTHS = {m: i + 1 for i, ms in enumerate([
    ["jan", "january"], ["feb", "february"], ["mar", "march"], ["apr", "april"], ["may"], ["jun", "june"],
    ["jul", "july"], ["aug", "august"], ["sep", "sept", "september"], ["oct", "october"], ["nov", "november"],
    ["dec", "december"]]) for m in ms}
MON = "|".join(sorted(MONTHS, key=len, reverse=True))
DATE_RE = re.compile(
    rf"\b(?:(?P<m1>{MON})\.?\s+(?P<d1>\d{{1,2}})(?:st|nd|rd|th)?(?:,\s*|\s+)(?P<y1>\d{{4}})"
    rf"|(?P<d2>\d{{1,2}})(?:st|nd|rd|th)?\s+(?:day\s+of\s+)?(?P<m2>{MON})\.?,?\s+(?P<y2>\d{{4}})"
    r"|(?P<m3>\d{1,2})[/-](?P<d3>\d{1,2})[/-](?P<y3>\d{4}|\d{2})"
    r"|(?P<y4>\d{4})-(?P<m4>\d{2})-(?P<d4>\d{2}))\b", re.I)
KEYS = [("adopted", r"adopt|entered|enter\s+into|establish|execut|dated|put\s+in\s+place|implement|sign|start|commenc"),
        ("modified", r"amend|modif"),
        ("other", r"terminat|expir|until|through|ending|end\s+on|cancel")]
KEY_RE = re.compile("|".join(f"(?P<{k}>{p})" for k, p in KEYS), re.I)
WINDOW = 100


def _date(m):
    try:
        if m.group("y1"):
            return dt.date(int(m.group("y1")), MONTHS[m.group("m1").lower()], int(m.group("d1")))
        if m.group("y2"):
            return dt.date(int(m.group("y2")), MONTHS[m.group("m2").lower()], int(m.group("d2")))
        if m.group("y3"):
            y = int(m.group("y3"))
            y = y + 2000 if y < 100 else y
            return dt.date(y, int(m.group("m3")), int(m.group("d3")))
        return dt.date(int(m.group("y4")), int(m.group("m4")), int(m.group("d4")))
    except (ValueError, KeyError):
        return None


def plan_dates(text):
    """[(date, kind)] for the adopted / modified dates in text."""
    out, prev_end = [], 0
    for m in DATE_RE.finditer(text or ""):
        d = _date(m)
        ctx = text[max(prev_end, m.start() - WINDOW):m.start()]
        prev_end = m.end()
        kinds = [k.lastgroup for k in KEY_RE.finditer(ctx)]
        if d and kinds and kinds[-1] in ("adopted", "modified") and 1990 <= d.year <= 2030:
            out.append((d, kinds[-1]))
    return out


SCHEMA = ArrayType(StructType([StructField("d", DateType()), StructField("kind", StringType())]))


def main():
    spark = (SparkSession.builder.appName("insiderwatch-phase5e-plan-age")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
             .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    quarters = [f"{y}q{q}" for y in range(config.START_YEAR, config.END_YEAR + 1) for q in range(1, 5)]

    texts = plan_texts(spark, quarters).cache()
    parsed = (texts.select("text").distinct()
              .withColumn("dates", F.udf(plan_dates, SCHEMA)("text")))
    flags = (spark.read.parquet(f"{config.HDFS_GOLD}/plan_flags").where("plan_text")
             .select("accession_number", "trans_sk", "trans_code", "trans_date"))
    cand = (flags.join(texts, ["accession_number", "trans_sk"], "left").join(parsed, "text", "left")
            .withColumn("c", F.explode_outer("dates"))
            .withColumn("ok", F.col("c.d") <= F.col("trans_date")))
    best = (cand.groupBy("accession_number", "trans_sk", "trans_code", "trans_date")
            .agg(F.max(F.when(F.col("ok"), F.struct(F.col("c.d").alias("d"), F.col("c.kind").alias("kind")))).alias("b"),
                 F.max(F.col("c.d").isNotNull().cast("int")).alias("any_date")))
    out = (best.select("accession_number", "trans_sk", "trans_code", "trans_date",
                       F.col("b.d").alias("plan_adopt_date"), F.col("b.kind").alias("plan_date_kind"),
                       F.datediff("trans_date", F.col("b.d")).alias("plan_age_days"),
                       F.col("b.d").isNotNull().alias("parse_ok"),
                       ((F.col("any_date") == 1) & F.col("b.d").isNull()).alias("only_future_dates")))
    out.write.mode("overwrite").parquet(f"{config.HDFS_GOLD}/plan_age")

    pa = spark.read.parquet(f"{config.HDFS_GOLD}/plan_age").cache()
    print(f"plan trades: {pa.count():,} | parsed: {pa.where('parse_ok').count():,}")
    print("parse rate by year and code:")
    (pa.groupBy(F.year("trans_date").alias("year"), "trans_code")
     .agg(F.count("*").alias("n"), F.round(F.avg(F.col("parse_ok").cast("int")), 3).alias("parse_ok"),
          F.round(F.avg(F.when(F.col("plan_date_kind") == "modified", 1).when(F.col("parse_ok"), 0)), 3).alias("modified_share"),
          F.round(F.avg(F.col("only_future_dates").cast("int")), 4).alias("only_future"),
          F.expr("percentile_approx(plan_age_days, 0.5)").alias("median_age"))
     .where("year BETWEEN 2015 AND 2025").orderBy("year", "trans_code").show(30))
    print("plan age buckets:")
    (pa.where("parse_ok").withColumn("bucket", F.when(F.col("plan_age_days") < 30, "a <30")
                                     .when(F.col("plan_age_days") < 90, "b 30-89").when(F.col("plan_age_days") < 180, "c 90-179")
                                     .otherwise("d 180+"))
     .groupBy("bucket", F.when(F.col("trans_date") >= "2023-04-01", "after").otherwise("before").alias("period"))
     .count().orderBy("bucket", "period").show())
    ex = pa.join(texts, ["accession_number", "trans_sk"])
    print("10 random parsed examples:")
    for r in ex.where("parse_ok").select("text", "trans_date", "plan_adopt_date", "plan_date_kind", "plan_age_days") \
               .dropDuplicates(["text"]).orderBy(F.rand(7)).limit(10).collect():
        print(f"- [{r.trans_date} -> {r.plan_adopt_date} {r.plan_date_kind}, {r.plan_age_days} d] {r.text[:300]}")
    print("6 random unparsed examples:")
    for r in ex.where("NOT parse_ok").select("text", "trans_date").dropDuplicates(["text"]).orderBy(F.rand(7)).limit(6).collect():
        print(f"- [{r.trans_date}] {r.text[:300]}")
    spark.stop()


if __name__ == "__main__":
    main()
