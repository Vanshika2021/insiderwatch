"""Summarize insider/shared/routine/: label counts per year, an independent Spark SQL
recomputation of the reducer rule (MIN_YEAR from config), and 5 example insiders.

  spark-submit --master 'local[4]' --deploy-mode client --driver-memory 1600m jobs/checks/routine_summary.py
"""
from pyspark.sql import SparkSession, functions as F
spark = (SparkSession.builder.config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
import sys
import config
S = config.HDFS_RUN
SUFFIX = sys.argv[1] if len(sys.argv) > 1 else ""  # "_ps": routine_ps / mr_input_ps, keys like 320193_P
KEY = "string" if SUFFIX else "long"
r = (spark.read.option("sep", "\t").csv(f"{S}/routine{SUFFIX}").toDF("owner_cik", "year", "label", "months")
     .withColumn("owner_cik", F.col("owner_cik").cast(KEY)).withColumn("year", F.col("year").cast("int"))).cache()
print("COUNTS"); r.groupBy("year").pivot("label", ["routine", "opportunistic", "insufficient_history"]).count().orderBy("year").na.fill(0).show()

# Independent recomputation of the rule in Spark SQL
m = (spark.read.option("sep", "\t").csv(f"{S}/mr_input{SUFFIX}").toDF("owner_cik", "year", "month")
     .selectExpr(f"cast(owner_cik as {KEY}) owner_cik", "cast(year as int) year", "cast(month as int) month"))
m.createOrReplaceTempView("m")
spark.sql("SELECT DISTINCT owner_cik, year FROM m").createOrReplaceTempView("yrs")
chk = spark.sql(f"""
  WITH rt AS (SELECT DISTINCT a.owner_cik, a.year + 1 AS year
              FROM m a JOIN m b ON a.owner_cik=b.owner_cik AND a.month=b.month AND b.year=a.year-1
                       JOIN m c ON a.owner_cik=c.owner_cik AND a.month=c.month AND c.year=a.year-2)
  , np AS (SELECT y.owner_cik, y.year, count(p.year) AS n_prior
           FROM yrs y LEFT JOIN yrs p ON p.owner_cik=y.owner_cik AND p.year BETWEEN y.year-3 AND y.year-1
           GROUP BY y.owner_cik, y.year)
  SELECT np.owner_cik, np.year,
    CASE WHEN np.year - 3 < {config.MIN_YEAR} OR np.n_prior < 3 THEN 'insufficient_history'
         WHEN rt.owner_cik IS NOT NULL THEN 'routine' ELSE 'opportunistic' END label
  FROM np
  LEFT JOIN rt ON rt.owner_cik=np.owner_cik AND rt.year=np.year""")
diff = chk.join(r.select("owner_cik", "year", F.col("label").alias("mr")), ["owner_cik", "year"], "full_outer").where("label IS NULL OR mr IS NULL OR label <> mr")
print("CHECK spark_rows=%d mr_rows=%d mismatches=%d" % (chk.count(), r.count(), diff.count()))
if SUFFIX:
    print("COUNTS by code")
    (r.withColumn("code", F.substring_index("owner_cik", "_", -1)).groupBy("code", "year")
     .pivot("label", ["routine", "opportunistic", "insufficient_history"]).count().orderBy("code", "year").na.fill(0).show(40))
    sys.exit(0)

t = spark.read.parquet(f"{S}/silver/silver_trades").withColumn("year", F.year("trans_date"))
info = (t.groupBy("owner_cik", "year").agg(F.first("owner_name").alias("owner_name"), F.first("issuer_name").alias("issuer"),
        F.first("owner_role").alias("role"), F.count("*").alias("trades"),
        F.sum(F.when(F.col("trans_code") == "P", 1).otherwise(0)).alias("buys"), F.round(F.sum("value") / 1e6, 2).alias("value_musd")))
hist = m.groupBy("owner_cik", "year").agg(F.concat_ws(",", F.sort_array(F.collect_set("month"))).alias("ms")) \
        .groupBy("owner_cik").agg(F.concat_ws(" | ", F.sort_array(F.collect_list(F.concat_ws(":", "year", "ms")))).alias("history"))
e = r.join(info, ["owner_cik", "year"]).join(hist, "owner_cik")
ex = (e.where("label='routine' AND year=2025").orderBy(F.desc("trades")).limit(2)
      .unionByName(e.where("label='opportunistic' AND year=2025 AND buys>0").orderBy(F.desc("buys")).limit(2))
      .unionByName(e.where("label='insufficient_history' AND year=2025").orderBy(F.desc("trades")).limit(1)))
print("EXAMPLES")
for x in ex.collect():
    print("\t".join(str(x[c]) for c in ["owner_cik", "owner_name", "role", "issuer", "year", "label", "months", "trades", "buys", "value_musd", "history"]))
