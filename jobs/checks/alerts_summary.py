"""Summarize gold/alerts and gold/alerts_by_filing: score distributions, top 20 by each score, top 20
strong alerts by filing, top-500 overlap, score correlation, and how many top alerts are
direction-matched material events.

  PYTHONPATH=~/iw_pylibs spark-submit --master yarn --deploy-mode client --driver-memory 1g \
    --py-files config.py jobs/checks/alerts_summary.py
"""
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

import config

TOP = 500
QS = [0.01, 0.05, 0.25, 0.5, 0.75, 0.95, 0.99]
SHOW = ["owner_name", "owner_role", "issuer_name", "ticker", "trans_date", "trans_code", "value", "event_items",
        "days_to_event", "event_ar_5", "event_material", "direction_match", "label", "aff_10b5_1",
        "insider_median_value", "rule_score", "ml_score"]
SHOW_FILING = ["owner_name", "owner_role", "issuer_name", "ticker", "first_trans_date", "trans_codes", "n_trades",
               "total_value", "event_items", "days_to_event", "event_ar_5", "label", "max_rule_score", "max_ml_score"]


def dist(df, c):
    r = df.agg(F.count(c).alias("n"), F.mean(c).alias("mean"), F.stddev(c).alias("sd"),
               F.percentile_approx(c, QS, 10000).alias("q")).first()
    print(f"{c}: n={r.n:,} mean={r.mean:.4f} sd={r.sd:.4f} "
          + " ".join(f"p{int(q * 100)}={v:.4f}" for q, v in zip(QS, r.q)))


def main():
    spark = (SparkSession.builder.appName("insiderwatch-alerts-summary")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    a = spark.read.parquet(f"{config.HDFS_GOLD}/alerts").cache()
    n = a.count()
    print(f"ROWS {n:,}")
    f = spark.read.parquet(f"{config.HDFS_GOLD}/alerts_by_filing").cache()
    print(f"FILINGS {f.count():,} | ml scored trades {a.where('ml_score IS NOT NULL').count():,}"
          f" | no prior history (median null) {a.where('insider_median_value IS NULL').count():,}")
    print(f"STRONG trades {a.where('strong_alert').count():,} | filings {f.where('strong_alert').count():,}")
    print("LINKS", a.where("days_to_event IS NOT NULL").count(), "| material", a.where("event_material").count(),
          "| direction_match", a.where("direction_match").count(),
          "| material & direction_match", a.where("event_material AND direction_match").count())
    a.groupBy("label").count().orderBy("label").show()
    print("DIST")
    for c in ["rule_score", "ml_anomaly", "ml_score", "rs_event", "rs_proximity", "rs_size", "rs_role", "rs_history",
              "rs_10b5_1", "ar_5", "ar_20", "ar_60", "event_ar_5"]:
        dist(a, c)
    print("RULE_HIST")
    a.groupBy((F.floor(F.col("rule_score") / 10) * 10).alias("bucket")).count().orderBy("bucket").show(11)
    print("CORR rule_score vs ml_score (ml-scored trades):",
          round(a.where("ml_score IS NOT NULL").stat.corr("rule_score", "ml_score"), 4))

    for score in ["rule_score", "ml_score"]:
        print(f"TOP20 {score}")
        for r in a.where(f"{score} IS NOT NULL").orderBy(F.desc(score), F.desc("value")).limit(20).collect():
            print("\t".join(str(r[c]) for c in SHOW))
    print("TOP20 strong_alert filings")
    for r in (f.where("strong_alert").orderBy(F.desc("max_rule_score"), F.desc("max_ml_score"), F.desc("total_value"))
              .limit(20).collect()):
        print("\t".join(str(r[c]) for c in SHOW_FILING))

    ranked = {}
    for score in ["rule_score", "ml_score"]:
        w = Window.orderBy(F.desc(score), F.desc("value"), "accession_number", "trans_sk")
        ranked[score] = a.where(f"{score} IS NOT NULL").withColumn("rk", F.row_number().over(w)).where(f"rk <= {TOP}") \
                         .select("rk", "accession_number", "trans_sk", "event_material", "direction_match", "trans_code", "label")
    both = ranked["rule_score"].join(ranked["ml_score"].select("accession_number", "trans_sk"), ["accession_number", "trans_sk"]).count()
    print(f"OVERLAP top {TOP}: {both} ({100.0 * both / TOP:.1f}%)")
    for score, top in ranked.items():
        for k in [20, TOP]:
            t = top.where(f"rk <= {k}")
            m = t.where("event_material AND direction_match").count()
            p = t.where("trans_code = 'P'").count()
            opp = t.where("label = 'opportunistic'").count()
            print(f"MATCHED {score} top {k}: {m} ({100.0 * m / k:.1f}%) | P: {p} | opportunistic: {opp}")
    spark.stop()


if __name__ == "__main__":
    main()
