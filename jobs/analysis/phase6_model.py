"""Phase 6: predict at trade time whether a trade is followed by a material 8-K on the right side.

Label (per trade): the issuer files an 8-K / 8-K/A 1..30 trading days after the trade, the nearest *material* one
(ties: lower accession; the same linking rule as gold/alerts) has |ar_5| >= the material cutoff, and it moved in
the trade's direction (P and ar_5 > 0, or S and ar_5 < 0).
  * Leakage fix: the cutoff is the 90th percentile of |ar_5| over 8-Ks filed in the TRAIN years only (2015-2021),
    not over all years as in event_returns.material. The all-years label (alerts.event_material AND
    direction_match) is kept as label_orig for a sensitivity check.
  * Purge: a trade is kept only if its whole 30-trading-day label window ends inside its own split, so no train
    label looks at 2022 events and no validation label looks at 2023 events. Test trades whose window runs past
    the last trading day in the data are dropped (their label is incomplete).
Features: only what is known when the Form 4 is filed (see FEATURES below and runs/phase6.md).
Split by year of trans_date: train 2015-2021, validate 2022, test 2023-2025. Validation picks the model settings;
the test set is scored once. Baselines: rule_score (v1), ml_score and the trade-time parts of rule_score.

Sample: gold/alerts_v2 trades (price_outlier / value_outlier already excluded) with a close on the trade date
(price_flag != no_close), so the issuer is priced and 8-K materiality is mostly known.

Outputs (new paths, overwritten only by this job): <out-gold>/features, <out-gold>/predictions,
<out-gold>/models/{lr,gbt}; metrics.json and curve.csv in --out (local dir on the driver).

  IW_RUN=full spark-submit --master yarn --deploy-mode client --driver-memory 1g --executor-memory 4g \
    --num-executors 4 --py-files config.py,jobs/returns.py jobs/analysis/phase6_model.py --out ~/iw_phase6
"""
import argparse
import json
import math
import os

from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

import config
from returns import calendar, daily_returns

LINK_DAYS = 30
MATERIAL_PCT = 0.90
SPLITS = {"train": (2015, 2021), "val": (2022, 2022), "test": (2023, 2025)}
TOP = [0.01, 0.05]
CURVE = [0.002, 0.005, 0.01, 0.02, 0.03, 0.05, 0.075, 0.10, 0.15, 0.20, 0.30, 0.50]
SEED = 42
LR_GRID = [0.0, 0.001, 0.01]                         # regParam (L2)
GBT_GRID = [(4, 60), (6, 100)]                       # (maxDepth, maxIter)

# Feature -> why it is known when the Form 4 is filed. Printed into metrics.json for runs/phase6.md.
FEATURES = {
    "log_value": "log10(value + 1); shares x price are on the Form 4",
    "log_price": "log10(trade price); on the Form 4",
    "log2_vs_median": "log2(value / insider's median of earlier-dated trades), clipped to +-6; 0 with no history",
    "has_history": "1 if the insider has earlier-dated trades (point-in-time median exists)",
    "is_purchase": "trade code P vs S; on the Form 4",
    "is_officer": "role; on the Form 4", "is_director": "role; on the Form 4", "is_ten_pct": "role; on the Form 4",
    "is_routine": "routine label from years Y-1..Y-3 only", "is_opportunistic": "same, from years Y-1..Y-3",
    "plan": "10b5-1 checkbox or plan footnote/REMARKS; text of this filing",
    "young_plan": "plan adopted < 90 days before the trade; dates from this filing's footnotes",
    "plan_age_known": "1 if an adoption date was parsed from this filing (43% of pre-2023 plans, 90% from 2024)",
    "log_plan_age": "log1p(plan_age_days) when known, else 0",
    "filing_lag": "filing_date - trans_date in days, clipped to 0..60; known at filing",
    "n_lots_filing": "lots (rows) on this Form 4 filing",
    "filings_same_dir_20": "Form 4 filings for this issuer and direction filed in the 20 trading days before this filing",
    "ret_pre_5": "stock return, close[d0-6] -> close[d0-1]; prices before the trade day",
    "ret_pre_20": "stock return, close[d0-21] -> close[d0-1]",
    "ret_pre_60": "stock return, close[d0-61] -> close[d0-1]",
    "vol_60": "std of daily returns over trading days d0-60..d0-1",
    "has_px_hist": "1 if the 60-day pre-trade price history exists",
    "n_8k_252": "issuer's 8-Ks filed in the 252 trading days before the trade day",
    "mat_rate_504": "share of the issuer's priced 8-Ks in the prior 504 trading days that were material (train "
                    "cutoff); an 8-K counts only from its day +6, after its ar_5 window closed",
    "n_priced_504": "number of those priced 8-Ks",
    "days_since_202": "trading days since the issuer's last earnings 8-K (item 2.02) before the trade day, max 300",
    "has_202": "1 if the issuer filed an earnings 8-K before the trade day",
}


def events(spark, day0):
    ev = (spark.read.parquet(f"{config.HDFS_SILVER}/silver_events")
          .select("cik", "accession_number", "filing_date", "items")
          .join(spark.read.parquet(f"{config.HDFS_GOLD}/event_returns").select("cik", "accession_number", "ar_5"),
                ["cik", "accession_number"], "left")
          .join(day0.withColumnRenamed("event_date", "filing_date"), "filing_date")
          .where(F.col("d0").isNotNull()))
    return ev.select(F.col("cik").alias("issuer_cik"), F.col("d0").alias("e_d0"), "filing_date",
                     F.col("accession_number").alias("event_accession"), "ar_5",
                     F.array_contains(F.split(F.coalesce("items", F.lit("")), ","), "2.02").alias("is_202"))


def train_cutoff(ev):
    lo, hi = SPLITS["train"]
    return ev.where(F.year("filing_date").between(lo, hi) & F.col("ar_5").isNotNull()) \
             .agg(F.percentile_approx(F.abs("ar_5"), MATERIAL_PCT, 10000)).first()[0]


def label_trades(tr, ev, cutoff):
    """tr: key, issuer_cik, trans_code, t_d0 -> key, label, label_any, label_unknown."""
    key = ["accession_number", "trans_sk"]
    keys = (tr.select(*key, "issuer_cik", "trans_code", "t_d0")
            .withColumn("k", F.explode(F.sequence(F.lit(1), F.lit(LINK_DAYS))))
            .withColumn("e_d0", F.col("t_d0") + F.col("k")))
    j = (keys.join(ev.select("issuer_cik", "e_d0", "event_accession", "ar_5"), ["issuer_cik", "e_d0"])
         .withColumn("mat", F.coalesce(F.abs("ar_5") >= cutoff, F.lit(False)))
         .withColumn("right", ((F.col("trans_code") == "P") & (F.col("ar_5") > 0))
                     | ((F.col("trans_code") == "S") & (F.col("ar_5") < 0))))
    w = Window.partitionBy(*key).orderBy(F.desc("mat"), "k", "event_accession")
    wall = Window.partitionBy(*key)
    return (j.withColumn("rn", F.row_number().over(w))
            .withColumn("any_hit", F.max((F.col("mat") & F.coalesce("right", F.lit(False))).cast("int")).over(wall))
            .withColumn("any_mat", F.max(F.col("mat").cast("int")).over(wall))
            .withColumn("any_unknown", F.max(F.col("ar_5").isNull().cast("int")).over(wall))
            .where("rn = 1")
            .select(*key, (F.col("mat") & F.coalesce("right", F.lit(False))).cast("int").alias("label"),
                    F.col("any_hit").alias("label_any"),
                    ((F.col("any_mat") == 0) & (F.col("any_unknown") == 1)).cast("int").alias("label_unknown")))


def issuer_event_features(q, ev, cutoff):
    """q: distinct (issuer_cik, t_d0) -> 8-K history known before the trade day."""
    lit0 = F.lit(0)
    base = ev.select("issuer_cik", F.col("e_d0").alias("idx"), F.lit(1).alias("n_ev"),
                     F.when(F.col("is_202"), F.col("e_d0")).alias("last202"),
                     lit0.alias("n_mat"), lit0.alias("n_priced"), lit0.alias("is_q"))
    # materiality becomes known after the [0, +5] window closes: count it from day +6
    known = ev.where(F.col("ar_5").isNotNull()).select(
        "issuer_cik", (F.col("e_d0") + 6).alias("idx"), lit0.alias("n_ev"), F.lit(None).cast("int").alias("last202"),
        (F.abs("ar_5") >= cutoff).cast("int").alias("n_mat"), F.lit(1).alias("n_priced"), lit0.alias("is_q"))
    qq = q.select("issuer_cik", F.col("t_d0").alias("idx"), lit0.alias("n_ev"), F.lit(None).cast("int").alias("last202"),
                  lit0.alias("n_mat"), lit0.alias("n_priced"), F.lit(1).alias("is_q"))
    u = base.unionByName(known).unionByName(qq)
    o = Window.partitionBy("issuer_cik").orderBy("idx")
    return (u.select("issuer_cik", "idx", "is_q",
                     F.sum("n_ev").over(o.rangeBetween(-252, -1)).alias("n_8k_252"),
                     F.sum("n_mat").over(o.rangeBetween(-504, -1)).alias("n_mat_504"),
                     F.sum("n_priced").over(o.rangeBetween(-504, -1)).alias("n_priced_504"),
                     F.max("last202").over(o.rangeBetween(Window.unboundedPreceding, -1)).alias("last202"))
            .where("is_q = 1").dropDuplicates(["issuer_cik", "idx"])
            .select("issuer_cik", F.col("idx").alias("t_d0"), "n_8k_252", "n_mat_504", "n_priced_504", "last202"))


def price_features(q, px):
    """q: distinct (ticker, t_d0) -> pre-trade returns and volatility (closes up to day -1 only)."""
    pxt = px.join(F.broadcast(q.select("ticker").distinct()), "ticker")
    out = q
    for off in (1, 6, 21, 61):
        out = out.join(pxt.select("ticker", (F.col("idx") + off).alias("t_d0"), F.col("close").alias(f"c{off}")),
                       ["ticker", "t_d0"], "left")
    w = Window.partitionBy("ticker").orderBy("idx").rangeBetween(-59, 0)
    vol = (daily_returns(pxt).select("ticker", (F.col("idx") + 1).alias("t_d0"),
                                     F.stddev("r").over(w).alias("vol_60"), F.count("r").over(w).alias("vol_n")))
    out = out.join(vol, ["ticker", "t_d0"], "left")
    return out.select("ticker", "t_d0",
                      (F.col("c1") / F.col("c6") - 1).alias("ret_pre_5"), (F.col("c1") / F.col("c21") - 1).alias("ret_pre_20"),
                      (F.col("c1") / F.col("c61") - 1).alias("ret_pre_60"),
                      F.when(F.col("vol_n") >= 40, F.col("vol_60")).alias("vol_60"))


def build(spark, info):
    """Feature + label table, one row per sampled trade."""
    cal, day0, _, px = calendar(spark)
    ev = events(spark, day0).cache()
    c_train = train_cutoff(ev)
    c_all = spark.read.parquet(f"{config.HDFS_GOLD}/event_returns").select("material_cutoff").first()[0]
    info.update(cutoff_train=c_train, cutoff_all=c_all)
    print(f"material cutoff |ar_5|: train years {c_train:.4f}, all years {c_all:.4f}")

    st = spark.read.parquet(f"{config.HDFS_SILVER}/silver_trades").select("accession_number", "trans_sk", "filing_date")
    a = (spark.read.parquet(f"{config.HDFS_GOLD}/alerts_v2").withColumnRenamed("label", "hist_label")
         .where(F.col("price_flag") != "no_close")
         .join(st, ["accession_number", "trans_sk"], "left")
         .join(day0.withColumnRenamed("event_date", "trans_date").withColumnRenamed("d0", "t_d0"), "trans_date", "left")
         .join(day0.withColumnRenamed("event_date", "filing_date").withColumnRenamed("d0", "f_d0"), "filing_date", "left")
         .where(F.col("t_d0").isNotNull())
         .withColumn("f_d0", F.coalesce("f_d0", "t_d0"))
         .withColumn("year", F.year("trans_date"))
         .withColumn("split", F.when(F.col("year").between(*SPLITS["train"]), "train")
                     .when(F.col("year").between(*SPLITS["val"]), "val")
                     .when(F.col("year").between(*SPLITS["test"]), "test"))
         .where(F.col("split").isNotNull()))

    # purge: the label window (t_d0 + 30) must end inside the trade's own split (test: inside the data)
    ends = {s: cal.where(F.year("date") <= hi).agg(F.max("idx")).first()[0] for s, (_, hi) in SPLITS.items()}
    end = (F.when(F.col("split") == "train", ends["train"]).when(F.col("split") == "val", ends["val"])
           .otherwise(ends["test"]))
    a = a.withColumn("purged", F.col("t_d0") + LINK_DAYS > end)

    lab = label_trades(a, ev, c_train)
    a = (a.join(lab, ["accession_number", "trans_sk"], "left").fillna(0, ["label", "label_any", "label_unknown"])
         .withColumn("label_orig", (F.coalesce("event_material", F.lit(False)) & F.col("direction_match")).cast("int")))

    # insider activity: Form 4 filings for the issuer and direction in the 20 trading days before this filing
    fil = (a.select("issuer_cik", "trans_code", "f_d0", "owner_cik", "accession_number").distinct()
           .groupBy("issuer_cik", "trans_code", "f_d0").count())
    o = Window.partitionBy("issuer_cik", "trans_code").orderBy("f_d0").rangeBetween(-20, -1)
    fil = fil.select("issuer_cik", "trans_code", "f_d0",
                     F.coalesce(F.sum("count").over(o), F.lit(0)).alias("filings_same_dir_20"))
    lots = a.groupBy("accession_number").agg(F.count("*").alias("n_lots_filing"))

    ief = issuer_event_features(a.select("issuer_cik", "t_d0").distinct(), ev, c_train)
    pf = price_features(a.select("ticker", "t_d0").distinct(), px)
    a = (a.join(fil, ["issuer_cik", "trans_code", "f_d0"], "left").join(lots, "accession_number", "left")
         .join(ief, ["issuer_cik", "t_d0"], "left").join(pf, ["ticker", "t_d0"], "left"))

    d = lambda c: F.coalesce(F.col(c).cast("double"), F.lit(0.0))
    clip = lambda x, lo, hi: F.least(F.lit(float(hi)), F.greatest(F.lit(float(lo)), x))
    eq = lambda c, v: (F.col(c) == v).cast("double")
    f = a.select(
        "accession_number", "trans_sk", "ticker", "issuer_cik", "issuer_name", "owner_cik", "owner_name",
        "trans_code", "trans_date", "filing_date", "year", "split", "purged", "label", "label_any", "label_unknown",
        "label_orig", "rule_score_v1", "rule_score", "ml_score",
        (d("rs_size") + d("rs_role") + d("rs_history") + d("rs_10b5_1_v1")).alias("rule_tradetime"),
        F.log10(F.col("value") + 1).alias("log_value"),
        F.log10(F.greatest(F.col("price"), F.lit(0.01))).alias("log_price"),
        F.coalesce(clip(F.log2(F.greatest("value_vs_median", F.lit(1e-6))), -6, 6), F.lit(0.0)).alias("log2_vs_median"),
        F.col("insider_median_value").isNotNull().cast("double").alias("has_history"),
        eq("trans_code", "P").alias("is_purchase"),
        eq("owner_role", "officer").alias("is_officer"), eq("owner_role", "director").alias("is_director"),
        eq("owner_role", "10% owner").alias("is_ten_pct"),
        eq("hist_label", "routine").alias("is_routine"), eq("hist_label", "opportunistic").alias("is_opportunistic"),
        d("plan").alias("plan"), d("young_plan").alias("young_plan"),
        (F.col("plan") & F.col("plan_age_days").isNotNull()).cast("double").alias("plan_age_known"),
        F.when(F.col("plan") & F.col("plan_age_days").isNotNull(),
               F.log1p(F.greatest(F.col("plan_age_days"), F.lit(0)).cast("double"))).otherwise(0.0).alias("log_plan_age"),
        clip(F.coalesce(F.datediff("filing_date", "trans_date").cast("double"), F.lit(2.0)), 0, 60).alias("filing_lag"),
        d("n_lots_filing").alias("n_lots_filing"), d("filings_same_dir_20").alias("filings_same_dir_20"),
        clip(d("ret_pre_5"), -1, 5).alias("ret_pre_5"), clip(d("ret_pre_20"), -1, 5).alias("ret_pre_20"),
        clip(d("ret_pre_60"), -1, 5).alias("ret_pre_60"), clip(d("vol_60"), 0, 1).alias("vol_60"),
        F.col("vol_60").isNotNull().cast("double").alias("has_px_hist"),
        d("n_8k_252").alias("n_8k_252"),
        F.coalesce(F.col("n_mat_504") / F.col("n_priced_504"), F.lit(0.0)).alias("mat_rate_504"),
        d("n_priced_504").alias("n_priced_504"),
        F.coalesce(F.least(F.lit(300.0), (F.col("t_d0") - F.col("last202")).cast("double")), F.lit(300.0)).alias("days_since_202"),
        F.col("last202").isNotNull().cast("double").alias("has_202"))
    assert [c for c in FEATURES if c not in f.columns] == []
    return f


def prob1(model, df, name):
    return model.transform(df).withColumn(name, vector_to_array("probability")[1]).drop(
        "rawPrediction", "probability", "prediction")


def auc(df, score, metric, label="label"):
    ev = BinaryClassificationEvaluator(rawPredictionCol=score, labelCol=label, metricName=metric)
    return ev.evaluate(df.select(F.col(score).cast("double").alias(score), F.col(label).cast("double").alias(label)))


def ranked(df, score, label="label"):
    """label ordered by score desc; ties broken by a fixed hash so they do not favor either class."""
    w = Window.orderBy(F.desc(score), F.xxhash64("accession_number", "trans_sk", F.lit(SEED)))
    return df.select(F.col(label).alias("y"), F.row_number().over(w).alias("rk"))


def precision_at(df, score, fracs, label="label"):
    n = df.count()
    r = ranked(df, score, label)
    cuts = {q: max(1, int(math.ceil(q * n))) for q in fracs}
    row = r.agg(*[F.avg(F.when(F.col("rk") <= c, F.col("y"))).alias(f"p{i}") for i, c in enumerate(cuts.values())]).first()
    return {q: row[f"p{i}"] for i, q in enumerate(cuts)}


def evaluate(df, scores, label="label"):
    out = {}
    base = df.agg(F.avg(label)).first()[0]
    for s in scores:
        pk = precision_at(df, s, CURVE, label)
        out[s] = {"roc_auc": auc(df, s, "areaUnderROC", label), "pr_auc": auc(df, s, "areaUnderPR", label),
                  **{f"prec_top{int(q * 100)}": pk[q] for q in TOP}, "curve": pk}
        print(f"  {s:16s} ROC {out[s]['roc_auc']:.4f}  PR {out[s]['pr_auc']:.4f}  "
              f"P@1% {pk[0.01]:.4f}  P@5% {pk[0.05]:.4f}  (base {base:.4f})")
    return base, out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True, help="local dir on the driver for metrics.json / curve.csv")
    ap.add_argument("--out-gold", default=None, help="HDFS dir for features, predictions, models")
    ap.add_argument("--silver", default=None, help="override config.HDFS_SILVER (local tests)")
    ap.add_argument("--gold", default=None, help="override config.HDFS_GOLD (local tests)")
    args = ap.parse_args()
    if args.silver:
        config.HDFS_SILVER = args.silver
    if args.gold:
        config.HDFS_GOLD = args.gold
    out_gold = args.out_gold or f"{config.HDFS_GOLD}/phase6"
    os.makedirs(args.out, exist_ok=True)

    spark = (SparkSession.builder.appName("insiderwatch-phase6")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
             .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    info = {"features": FEATURES, "splits": SPLITS}
    f = build(spark, info)
    f.write.mode("overwrite").partitionBy("split").parquet(f"{out_gold}/features")
    f = spark.read.parquet(f"{out_gold}/features")

    counts = (f.groupBy("split", "purged").agg(F.count("*").alias("n"), F.sum("label").alias("pos"),
                                                F.sum("label_orig").alias("pos_orig"), F.sum("label_any").alias("pos_any"),
                                                F.sum("label_unknown").alias("unknown")).collect())
    info["counts"] = [r.asDict() for r in counts]
    for r in sorted(info["counts"], key=lambda r: (r["split"], r["purged"])):
        print(f"{r['split']:5s} purged={r['purged']!s:5s} n={r['n']:,} pos={r['pos']:,} ({r['pos'] / r['n']:.4f}) "
              f"orig={r['pos_orig']:,} any={r['pos_any']:,} unknown={r['unknown']:,}")

    feats = list(FEATURES)
    va = VectorAssembler(inputCols=feats, outputCol="features")
    data = {s: va.transform(f.where((F.col("split") == s) & ~F.col("purged"))).cache() for s in SPLITS}
    tr, va_, te = data["train"], data["val"], data["test"]

    # model selection on validation PR-AUC
    sel = {}
    best_lr = None
    for reg in LR_GRID:
        m = LogisticRegression(featuresCol="features", labelCol="label", regParam=reg, maxIter=100).fit(tr)
        pr = auc(prob1(m, va_, "p"), "p", "areaUnderPR")
        print(f"val LR regParam={reg}: PR-AUC {pr:.4f}")
        sel[f"lr_reg{reg}"] = pr
        if best_lr is None or pr > best_lr[0]:
            best_lr = (pr, reg, m)
    best_gbt = None
    for depth, iters in GBT_GRID:
        m = GBTClassifier(featuresCol="features", labelCol="label", maxDepth=depth, maxIter=iters, stepSize=0.1,
                          subsamplingRate=0.8, seed=SEED).fit(tr)
        pr = auc(prob1(m, va_, "p"), "p", "areaUnderPR")
        print(f"val GBT depth={depth} iters={iters}: PR-AUC {pr:.4f}")
        sel[f"gbt_d{depth}_n{iters}"] = pr
        if best_gbt is None or pr > best_gbt[0]:
            best_gbt = (pr, (depth, iters), m)
    info["selection_val_pr_auc"] = sel
    info["chosen"] = {"lr_regParam": best_lr[1], "gbt_depth_iters": best_gbt[1]}
    lr, gbt = best_lr[2], best_gbt[2]
    lr.write().overwrite().save(f"{out_gold}/models/lr")
    gbt.write().overwrite().save(f"{out_gold}/models/gbt")

    # predictions for every split (purged rows included, flagged)
    allf = va.transform(f)
    pred = prob1(gbt, prob1(lr, allf, "p_lr"), "p_gbt").drop("features")
    pred.select("accession_number", "trans_sk", "ticker", "issuer_cik", "owner_cik", "trans_code", "trans_date", "year",
                "split", "purged", "label", "label_orig", "p_lr", "p_gbt", "rule_score_v1", "rule_score", "ml_score",
                "rule_tradetime").write.mode("overwrite").partitionBy("split").parquet(f"{out_gold}/predictions")
    p = spark.read.parquet(f"{out_gold}/predictions").where(~F.col("purged"))
    p = p.withColumn("ml_score_f", F.coalesce("ml_score", F.lit(-1.0))).cache()

    scores = ["p_gbt", "p_lr", "rule_score_v1", "rule_score", "ml_score_f", "rule_tradetime"]
    res = {}
    for s in ("val", "test"):
        print(f"\n== {s}")
        base, m = evaluate(p.where(F.col("split") == s), scores)
        res[s] = {"base_rate": base, "metrics": m}
    print("\n== test, ml-scored trades only (value >= $10k)")
    base, m = evaluate(p.where((F.col("split") == "test") & F.col("ml_score").isNotNull()), scores)
    res["test_ml_scored"] = {"base_rate": base, "metrics": m}
    print("\n== test, label_orig (all-years cutoff, Phase 4 link)")
    base, m = evaluate(p.where(F.col("split") == "test"), scores, label="label_orig")
    res["test_label_orig"] = {"base_rate": base, "metrics": m}
    res["test_by_year"] = {}
    for y in range(SPLITS["test"][0], SPLITS["test"][1] + 1):
        print(f"\n== test {y}")
        base, m = evaluate(p.where(F.col("year") == y), ["p_gbt", "p_lr", "rule_tradetime"])
        res["test_by_year"][y] = {"base_rate": base, "metrics": m}
    info["results"] = res

    # feature importances: GBT gain, LR coefficient x train std (effect of a 1-sd change in log-odds)
    sds = tr.agg(*[F.stddev(c).alias(c) for c in feats]).first().asDict()
    info["importance"] = {c: {"gbt": float(gbt.featureImportances[i]), "lr_coef": float(lr.coefficients[i]),
                              "lr_std_coef": float(lr.coefficients[i]) * (sds[c] or 0.0)} for i, c in enumerate(feats)}
    for c, v in sorted(info["importance"].items(), key=lambda kv: -kv[1]["gbt"]):
        print(f"  {c:20s} gbt {v['gbt']:.4f}  lr_std {v['lr_std_coef']:+.4f}")
    info["paths"] = {k: f"{out_gold}/{k}" for k in ("features", "predictions", "models/lr", "models/gbt")}

    with open(os.path.join(args.out, "metrics.json"), "w") as fh:
        json.dump(info, fh, indent=1, default=str)
    with open(os.path.join(args.out, "curve.csv"), "w") as fh:
        fh.write("score,top_frac,precision\n")
        for s in scores:
            for q, v in res["test"]["metrics"][s]["curve"].items():
                fh.write(f"{s},{q},{v}\n")
    print(f"\nwrote {args.out}/metrics.json and curve.csv")
    spark.stop()


if __name__ == "__main__":
    main()
