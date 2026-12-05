"""Spot-check gold returns: recompute ar_k by hand from silver_prices for an AAPL earnings 8-K,
an 8-K filed on a market holiday, a trade dated on a Saturday and an NVDA trade; then print the
material share, AR distributions by item / role, and sample rows.

  spark-submit --master yarn --deploy-mode client --driver-memory 1g jobs/checks/returns_verify.py
"""
from pyspark.sql import SparkSession, functions as F
spark = SparkSession.builder.config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
S = "/user/va2652_nyu_edu/insider/shared"
p = spark.read.parquet(f"{S}/silver/silver_prices")
ev = spark.read.parquet(f"{S}/gold/event_returns")
tr = spark.read.parquet(f"{S}/gold/trade_returns")

def closes(tk, d, before, after):
    rows = p.where((F.col("ticker") == tk) & F.col("date").between(F.date_sub(F.lit(d), 10), F.date_add(F.lit(d), 120))).orderBy("date").collect()
    return [(r.date, r.close) for r in rows]

def spycal():
    return [r.date for r in p.where("ticker='SPY'").select("date").orderBy("date").collect()]
cal = spycal()

def check(kind, tk, d, base, hs, row):
    import bisect
    i0 = bisect.bisect_left(cal, d)
    px = dict(closes(tk, d, 0, 0)); spy = dict(closes("SPY", d, 0, 0))
    b = cal[i0 + base]
    out = []
    for k in hs:
        e = cal[i0 + k]
        r = px[e] / px[b] - 1; s = spy[e] / spy[b] - 1
        out.append((k, round(r - s, 6), round(row[f"ar_{k}"], 6)))
    print(kind, tk, d, "day0", cal[i0], "base", b, "| (k, hand ar, job ar):", out)

e = ev.where("ticker='AAPL' AND form='8-K' AND items LIKE '%2.02%' AND year=2024").orderBy("filing_date").first()
check("EVENT", "AAPL", e.filing_date, -1, [1, 5, 20], e)
e2 = ev.where("ar_20 IS NOT NULL AND filing_date <> day0_date").first()  # filed on a market holiday
if e2: check("EVENT(holiday)", e2.ticker, e2.filing_date, -1, [1, 5, 20], e2)
t2 = tr.where("ar_60 IS NOT NULL AND dayofweek(trans_date) = 7").first()  # traded on a Saturday
check("TRADE(sat)", t2.ticker, t2.trans_date, 0, [5, 20, 60], t2)
t = tr.where("ticker='NVDA' AND ar_60 IS NOT NULL").orderBy("trans_date").first()
check("TRADE", "NVDA", t.trans_date, 0, [5, 20, 60], t)

n = ev.where("ar_5 IS NOT NULL").count(); m = ev.where("material").count()
print(f"material share: {m}/{n} = {m / n:.4f}")
print("event rows with all ar null:", ev.where("ar_1 IS NULL AND ar_5 IS NULL AND ar_20 IS NULL").count(), "of", ev.count())
print("trade rows with all ar null:", tr.where("ar_5 IS NULL AND ar_20 IS NULL AND ar_60 IS NULL").count(), "of", tr.count())
print("trade price_flag mix:"); tr.groupBy("price_flag").count().show()
print("material by top items:")
(ev.where("ar_5 IS NOT NULL").select("material", F.explode("item_codes").alias("item"))
   .groupBy("item").agg(F.count("*").alias("n"), F.round(F.avg(F.col("material").cast("int")), 3).alias("material_rate"))
   .where("n > 5000").orderBy(F.desc("material_rate")).show(10))
print("trade AR by code and role (means / medians):")
(tr.groupBy("trans_code", "owner_role").agg(F.count("ar_20").alias("n"), F.round(F.mean("ar_20"), 4).alias("mean_ar_20"),
   F.round(F.expr("percentile_approx(ar_20, 0.5)"), 4).alias("median_ar_20"), F.round(F.mean("ar_60"), 4).alias("mean_ar_60"),
   F.round(F.expr("percentile_approx(ar_60, 0.5)"), 4).alias("median_ar_60")).orderBy("trans_code", "owner_role").show())
print("SAMPLE event_returns:")
for r in ev.where("ar_20 IS NOT NULL").orderBy(F.rand(7)).limit(5).collect():
    print("\t".join(str(r[c]) for c in ["ticker", "company", "form", "filing_date", "day0_date", "items", "ar_1", "ar_5", "ar_20", "material"]))
print("SAMPLE trade_returns:")
for r in tr.where("ar_60 IS NOT NULL").orderBy(F.rand(7)).limit(5).collect():
    print("\t".join(str(r[c]) for c in ["ticker", "owner_name", "owner_role", "trans_code", "trans_date", "day0_date", "shares", "price", "price_flag", "ar_5", "ar_20", "ar_60"]))
