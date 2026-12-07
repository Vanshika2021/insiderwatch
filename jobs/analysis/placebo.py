"""Phase 5c placebo test: do insiders time trades before material 8-Ks better than chance?

Trades: full/gold/alerts, 2015-2025 (price/value outliers already excluded), label = label_p / label_s
from routine_ps (missing -> insufficient_history). Each trade links, as in Phase 4, to its issuer's 8-K
filed 1..30 trading days after day 0 (nearest material one, else nearest). Metrics:
  (a) hit rate        = share of trades whose linked 8-K is material
  (b) direction match = among hits, (P and ar_5 > 0) or (S and ar_5 < 0)
  (c) signed return   = among hits, mean of ar_5 for P and -ar_5 for S (ar_5 winsorized 1/99%)
Placebo, seeds 0..99: each trade moves to a uniformly random trading day within +-365 calendar days of
its real date, excluding the real day0 +-30 trading days (same issuer, same P/S); metrics recomputed.

How: a lookup table of the 8-K each (issuer, day) would link to is built once (every 8-K covers the 30
days before it); real and placebo trades are equi-joined to it and aggregated per seed x breakdown cell
on the executors. Draws use xxhash64(trade, seed), so runs are reproducible.
--draw cluster moves all trades of one (issuer, trans_date, P/S) to the same placebo day instead, so lots of
one filing and same-day trades by several insiders stay together (honest spread for the z-scores).

  IW_RUN=full PYTHONPATH=~/iw_pylibs:~/iw_plotlibs spark-submit --master yarn --deploy-mode client \
    --driver-memory 1g --executor-memory 4g --num-executors 4 --py-files config.py,jobs/returns.py \
    jobs/analysis/placebo.py --out ~/iw_phase5c
"""
import argparse
import json
import os

import numpy as np
import pandas as pd
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

import config
from returns import calendar

YEARS = (2015, 2025)
LINK_DAYS, EXCLUDE_DAYS, PLACEBO_CAL_DAYS = 30, 30, 365
SEEDS = 100
DIMS = ["trans_code", "role", "label", "aff", "days_b", "etype"]
# breakdowns defined by the trade, and (hits only) by the linked event
TRADE_DIMS = ["trans_code", "role", "label", "aff"]
EVENT_DIMS = ["days_b", "etype"]


def event_type(items):
    return (F.when(items.contains("2.02"), "2.02 earnings").when(items.contains("1.01"), "1.01 agreement")
            .when(items.contains("5.02"), "5.02 exec change").otherwise("other"))


def trades_table(spark, cal, day0, n_days, draw="trade"):
    lab = (spark.read.option("sep", "\t").csv(f"{config.HDFS_ROUTINE}_ps").toDF("key", "year", "label", "months")
           .select(F.split("key", "_")[0].cast("long").alias("owner_cik"), F.split("key", "_")[1].alias("trans_code"),
                   F.col("year").cast("int").alias("year"), "label"))
    d = lambda name: day0.withColumnRenamed("d0", name)
    t = (spark.read.parquet(f"{config.HDFS_GOLD}/alerts")
         .where(~F.col("price_flag").isin("price_outlier", "value_outlier"))
         .withColumn("year", F.year("trans_date")).where(F.col("year").between(*YEARS))
         .drop("label")  # alerts' combined label; use the per-code label_p / label_s instead
         .join(lab, ["owner_cik", "trans_code", "year"], "left").fillna("insufficient_history", ["label"])
         .select("accession_number", "trans_sk", "issuer_cik", "trans_code", "trans_date", "label",
                 F.when(F.col("owner_role").isin("officer", "director", "10% owner"), F.col("owner_role"))
                  .otherwise("other").alias("role"),
                 F.when(F.col("aff_10b5_1"), "true").when(~F.col("aff_10b5_1"), "false")
                  .otherwise("unknown (pre-2023)").alias("aff"))
         .join(d("d0"), F.col("trans_date") == F.col("event_date")).drop("event_date")
         .where(F.col("d0").isNotNull())
         # placebo range: trading days with date in [trans_date - 365, trans_date + 365]
         .join(d("lo"), F.date_sub("trans_date", PLACEBO_CAL_DAYS) == F.col("event_date"), "left").drop("event_date")
         .join(d("hi_next"), F.date_add("trans_date", PLACEBO_CAL_DAYS + 1) == F.col("event_date"), "left")
         .drop("event_date")
         .withColumn("lo", F.coalesce("lo", F.lit(0)))
         .withColumn("hi", F.coalesce(F.col("hi_next") - 1, F.lit(n_days - 1))).drop("hi_next")
         .withColumn("tid", F.xxhash64("accession_number", "trans_sk") if draw == "trade"
                     else F.xxhash64("issuer_cik", "trans_date", "trans_code")))
    return t


def link_table(spark, day0, issuers):
    """(issuer_cik, d0) -> the 8-K a trade on day d0 links to: filed d0+1..d0+30, nearest material first."""
    er = spark.read.parquet(f"{config.HDFS_GOLD}/event_returns").select("cik", "accession_number", "ar_5", "material")
    lo, hi = er.approxQuantile("ar_5", [0.01, 0.99], 0.0001)
    ev = (spark.read.parquet(f"{config.HDFS_SILVER}/silver_events")
          .select("cik", "accession_number", "filing_date", F.coalesce("items", F.lit("")).alias("items"))
          .join(issuers.withColumnRenamed("issuer_cik", "cik"), "cik", "left_semi")
          .join(er, ["cik", "accession_number"], "left")
          .join(day0.withColumnRenamed("event_date", "filing_date"), "filing_date").where(F.col("d0").isNotNull())
          .select(F.col("cik").alias("issuer_cik"), F.col("d0").alias("e_d0"), "accession_number",
                  F.coalesce("material", F.lit(False)).alias("material"),
                  F.least(F.greatest("ar_5", F.lit(lo)), F.lit(hi)).alias("ar5"), event_type(F.col("items")).alias("etype")))
    w = Window.partitionBy("issuer_cik", "d0").orderBy(F.desc("material"), "days", "accession_number")
    link = (ev.withColumn("days", F.explode(F.sequence(F.lit(1), F.lit(LINK_DAYS))))
            .withColumn("d0", F.col("e_d0") - F.col("days"))
            .withColumn("rn", F.row_number().over(w)).where("rn = 1")
            .select("issuer_cik", "d0", "days", "material", "ar5", "etype"))
    span = ev.groupBy("issuer_cik").agg(F.min("e_d0").alias("first_e"), F.max("e_d0").alias("last_e"))
    return link, span, (lo, hi)


def cells(linked, seed_col):
    """Aggregate linked trades to (seed, breakdown cell) counts."""
    hit = F.coalesce(F.col("material"), F.lit(False))
    dm = hit & (((F.col("trans_code") == "P") & (F.col("ar5") > 0)) | ((F.col("trans_code") == "S") & (F.col("ar5") < 0)))
    signed = F.when(hit & F.col("ar5").isNotNull(), F.when(F.col("trans_code") == "P", F.col("ar5")).otherwise(-F.col("ar5")))
    return (linked.withColumn("days_b", F.when(hit, F.when(F.col("days") <= 5, "1-5").otherwise("6-30")))
            .withColumn("etype", F.when(hit, F.col("etype")))
            .groupBy(seed_col, *DIMS)
            .agg(F.count("*").alias("n"), F.sum(hit.cast("long")).alias("hits"), F.sum(dm.cast("long")).alias("dm"),
                 F.sum(signed).alias("signed_sum"), F.count(signed).alias("signed_n")))


def metrics(df, dim=None, value=None):
    """(a), (b), (c) per seed for one breakdown cell. Event dims: hits are those whose event is in the cell;
    n stays all trades so the hit rate is P(material 8-K of that kind within 30 days)."""
    d = df if dim is None else df[df[dim] == value]
    n_all = df.groupby("seed")["n"].sum() if dim in EVENT_DIMS else d.groupby("seed")["n"].sum()
    g = d.groupby("seed")[["hits", "dm", "signed_sum", "signed_n"]].sum().reindex(n_all.index, fill_value=0)
    return pd.DataFrame({"n": n_all, "hit_rate": g.hits / n_all, "dm_rate": g.dm / g.hits.replace(0, np.nan),
                         "signed": g.signed_sum / g.signed_n.replace(0, np.nan), "hits": g.hits})


def compare(real, plac):
    out = {"n": int(real["n"].iloc[0]), "hits": int(real["hits"].iloc[0])}
    for m in ["hit_rate", "dm_rate", "signed"]:
        r, p = float(real[m].iloc[0]), plac[m].dropna().to_numpy()
        sd = float(p.std(ddof=1)) if len(p) > 1 else float("nan")
        out[m] = {"real": r, "placebo_mean": float(p.mean()), "p2_5": float(np.percentile(p, 2.5)),
                  "p97_5": float(np.percentile(p, 97.5)), "sd": sd, "z": (r - p.mean()) / sd if sd > 0 else None,
                  "p_emp": float((p >= r).mean())}
    return out


def charts(res, plac_cells, out, cluster=None):
    """chart.png: histogram of the placebo direction-match rates (per-trade draws, and clustered draws
    if given) with the real rate; breakdown.png: dot plot of real vs placebo per breakdown cell."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    # Reference palette (dataviz skill): real = categorical slot 1 blue; placebo = neutral gray baselines.
    blue, gray, gray_lt, surface, ink, ink2, grid = "#2a78d6", "#6f6e69", "#b9b8b2", "#fcfcfb", "#0b0b0b", "#52514e", "#e4e3df"

    def style(ax):
        ax.set_facecolor(surface)
        for side in ["top", "right", "left"]:
            ax.spines[side].set_visible(False)
        ax.spines["bottom"].set_color(grid)
        ax.tick_params(colors=ink2, labelsize=8.5)

    # 1. histogram
    r = res["all"]["dm_rate"]["real"] * 100
    series = [("Placebo, per trade", gray, metrics(plac_cells)["dm_rate"].to_numpy() * 100)]
    if cluster is not None:
        series.append(("Placebo, clustered by issuer-day", gray_lt,
                       metrics(cluster)["dm_rate"].to_numpy() * 100))
    allv = np.concatenate([v for _, _, v in series] + [[r]])
    lo, hi = allv.min(), allv.max()
    bins = np.arange(np.floor(lo * 4) / 4 - 0.25, np.ceil(hi * 4) / 4 + 0.5, 0.25)
    fig, ax = plt.subplots(figsize=(7.2, 4.2), dpi=200)
    fig.patch.set_facecolor(surface)
    style(ax)
    for i, (name, color, v) in enumerate(series):
        if i == 0:   # per-trade placebo: filled bars
            ax.hist(v, bins=bins, color=color, edgecolor=surface, linewidth=1, label=f"{name} (mean {v.mean():.1f}%)")
        else:        # clustered placebo: outline, so neither distribution hides the other
            ax.hist(v, bins=bins, histtype="step", color=ink2, linewidth=1.4, label=f"{name} (mean {v.mean():.1f}%)")
    ax.axvline(r, color=blue, linewidth=2, label=f"Real trades ({r:.1f}%)")
    ax.set_xlim(lo - 1, hi + 1)
    ax.set_xlabel("Direction-match rate among trades followed by a material 8-K (%)", color=ink2, fontsize=9)
    ax.set_ylabel("Placebo runs (of 100)", color=ink2, fontsize=9)
    ax.yaxis.grid(True, color=grid, linewidth=0.6)
    ax.set_axisbelow(True)
    ax.set_title("Real insider timing vs 100 random-date placebos, 2015–2025", color=ink, fontsize=11.5, loc="left", pad=22)
    ax.text(0, 1.02, "Clustered: all trades of one issuer, day and direction move to the same random day",
            transform=ax.transAxes, color=ink2, fontsize=8.5)
    ax.legend(frameon=False, fontsize=8, loc="upper left", bbox_to_anchor=(0.36, 0.92), labelcolor=ink)
    fig.tight_layout()
    fig.savefig(f"{out}/chart.png", facecolor=surface)

    # 2. dot plot per breakdown cell (cells with >= 200 real hits)
    rows = [(k, v) for k, v in res["breakdowns"].items() if v["hits"] >= 200]
    labels = [f"{k.split(': ', 1)[1]}  ·  {k.split(': ', 1)[0]}  (hits={v['hits']:,})" for k, v in rows]
    fig, ax = plt.subplots(figsize=(7.6, 0.3 * len(rows) + 1.5), dpi=200)
    fig.patch.set_facecolor(surface)
    style(ax)
    y = np.arange(len(rows))[::-1]
    real_v = np.array([100 * v["dm_rate"]["real"] for _, v in rows])
    pm = np.array([100 * v["dm_rate"]["placebo_mean"] for _, v in rows])
    plo = np.array([100 * v["dm_rate"]["p2_5"] for _, v in rows])
    phi = np.array([100 * v["dm_rate"]["p97_5"] for _, v in rows])
    ax.hlines(y, pm, real_v, color=grid, linewidth=2, zorder=1)
    ax.errorbar(pm, y, xerr=[pm - plo, phi - pm], fmt="o", color=gray, ecolor=gray, elinewidth=1.2, capsize=2.5,
                markersize=6, zorder=2, label="Placebo mean (2.5–97.5% of runs)")
    ax.plot(real_v, y, "o", color=blue, markersize=7, zorder=3, label="Real")
    for yy, v, p0 in zip(y, real_v, pm):
        ax.annotate(f"{v:.1f}%  (+{v - p0:.1f})" if v >= p0 else f"{v:.1f}%  ({v - p0:.1f})", (v, yy),
                    xytext=(7, 0), textcoords="offset points", va="center", fontsize=7.5, color=ink)
    ax.set_yticks(y, labels, fontsize=7.8, color=ink)
    ax.tick_params(axis="y", length=0)
    ax.axvline(50, color=ink2, linewidth=0.8, linestyle=(0, (3, 3)))
    ax.set_xlim(min(plo.min(), real_v.min()) - 2, max(phi.max(), real_v.max()) + 13)
    ax.set_xlabel("Direction-match rate among trades followed by a material 8-K (%)", color=ink2, fontsize=9)
    ax.xaxis.grid(True, color=grid, linewidth=0.6)
    ax.set_axisbelow(True)
    ax.set_title("Direction match: real vs placebo, by breakdown", color=ink, fontsize=11.5, loc="left", pad=26)
    ax.legend(frameon=False, fontsize=8.5, loc="lower left", bbox_to_anchor=(0, 1.0), ncol=2, labelcolor=ink,
              handlelength=1.2, borderaxespad=0.2)
    fig.tight_layout()
    fig.savefig(f"{out}/breakdown.png", facecolor=surface)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.expanduser("~/iw_phase5c"))
    ap.add_argument("--draw", choices=["trade", "cluster"], default="trade")
    a = ap.parse_args()
    out = a.out
    os.makedirs(out, exist_ok=True)
    spark = (SparkSession.builder.appName("insiderwatch-phase5c-placebo")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    cal, day0, _, _ = calendar(spark)
    n_days = cal.count()

    t = trades_table(spark, cal, day0, n_days, a.draw).cache()
    print(f"draw: {a.draw} | clusters: {t.select('tid').distinct().count():,}")
    link, span, (wlo, whi) = link_table(spark, day0, t.select("issuer_cik").distinct())
    link = link.cache()
    print(f"trades: {t.count():,} | link rows (issuer, day): {link.count():,} | ar_5 winsorized to [{wlo:.4f}, {whi:.4f}]")

    real = cells(t.join(link, ["issuer_cik", "d0"], "left").withColumn("seed", F.lit(-1)), "seed").toPandas()

    # placebo day: k-th of the candidates in [lo, hi] minus the excluded block [d0-30, d0+30]
    ex_lo, ex_hi = F.greatest("lo", F.col("d0") - EXCLUDE_DAYS), F.least("hi", F.col("d0") + EXCLUDE_DAYS)
    ex_len = F.greatest(F.lit(0), ex_hi - ex_lo + 1)
    p = (t.withColumn("ex_lo", ex_lo).withColumn("ex_len", ex_len)
         .withColumn("cand", F.col("hi") - F.col("lo") + 1 - F.col("ex_len")).where(F.col("cand") > 0)
         .withColumn("seed", F.explode(F.sequence(F.lit(0), F.lit(SEEDS - 1))))
         .withColumn("k", F.pmod(F.xxhash64("tid", "seed"), F.col("cand")))
         .withColumn("pd0", F.col("lo") + F.col("k"))
         .withColumn("pd0", F.when(F.col("pd0") >= F.col("ex_lo"), F.col("pd0") + F.col("ex_len")).otherwise(F.col("pd0")))
         .select("seed", "issuer_cik", "trans_code", "role", "label", "aff", F.col("pd0").alias("d0")))
    plac = cells(p.join(link, ["issuer_cik", "d0"], "left"), "seed").toPandas()

    # diagnostics: placebo days inside the excluded block (must be 0) and outside the issuer's 8-K span
    chk = (p.where("seed < 5").join(t.select("issuer_cik").distinct(), "issuer_cik")
           .join(span, "issuer_cik", "left")
           .agg(F.count("*").alias("n"),
                F.sum(((F.col("d0") < F.col("first_e") - LINK_DAYS) | (F.col("d0") >= F.col("last_e"))).cast("long")).alias("outside"))
           .first())
    real_out = (t.join(span, "issuer_cik", "left")
                .agg(F.sum(((F.col("d0") < F.col("first_e") - LINK_DAYS) | (F.col("d0") >= F.col("last_e"))).cast("long")).alias("o"),
                     F.count("*").alias("n")).first())
    leak = (t.withColumn("seed", F.explode(F.sequence(F.lit(0), F.lit(4))))
            .withColumn("ex_lo", ex_lo).withColumn("ex_len", ex_len)
            .withColumn("cand", F.col("hi") - F.col("lo") + 1 - F.col("ex_len"))
            .withColumn("k", F.pmod(F.xxhash64("tid", "seed"), F.col("cand")))
            .withColumn("pd0", F.col("lo") + F.col("k"))
            .withColumn("pd0", F.when(F.col("pd0") >= F.col("ex_lo"), F.col("pd0") + F.col("ex_len")).otherwise(F.col("pd0")))
            .where((F.abs(F.col("pd0") - F.col("d0")) <= EXCLUDE_DAYS) | (F.col("pd0") < F.col("lo")) | (F.col("pd0") > F.col("hi")))
            .count())
    spark.stop()
    diag = {"placebo_outside_issuer_span": chk.outside / chk.n, "real_outside_issuer_span": real_out.o / real_out.n,
            "placebo_days_violating_window": leak}
    print("diagnostics:", diag)

    res = {"source": config.HDFS_GOLD, "years": YEARS, "seeds": SEEDS, "draw": a.draw, "ar5_winsor": [wlo, whi], "diagnostics": diag,
           "all": compare(metrics(real), metrics(plac)), "breakdowns": {}}
    values = {d: sorted(v for v in real[d].dropna().unique()) for d in DIMS}
    names = {"trans_code": "P/S", "role": "role", "label": "label", "aff": "10b5-1", "days_b": "days", "etype": "event"}
    for d in DIMS:
        for v in values[d]:
            res["breakdowns"][f"{names[d]}: {v}"] = compare(metrics(real, d, v), metrics(plac, d, v))
    with open(f"{out}/results.json", "w") as f:
        json.dump(res, f, indent=1)
    real.to_csv(f"{out}/real_cells.csv", index=False)
    plac.to_csv(f"{out}/placebo_cells.csv", index=False)
    charts(res, plac, out)
    print(json.dumps(res["all"], indent=1))


if __name__ == "__main__":
    main()
