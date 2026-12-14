"""Phase 5g Part A: do insiders avoid trading just before earnings (blackout windows)?

Earnings date = filing date of the issuer's 8-K with item 2.02 (form 8-K only; an 8-K/A re-filing is not a new
earnings date), mapped to day 0 on SPY's calendar. Each trading day between two consecutive earnings 8-Ks of an
issuer (at most MAX_GAP trading days apart, so the issuer is on a regular reporting calendar) gets
since_last (0 on the earnings day) and to_next (1 on the day before the next one). Windows:
  win    day 0 | pre 1-20 (blackout proxy: to_next <= 20) | post 1-20 (open window) | mid | no calendar
  win40  the same with a 40-day pre window (sensitivity)
  rel    signed position to the nearest earnings 8-K (-1 = the day before, 0 = the day of), |rel| <= 63
Trades as in Phase 5c/5d (jobs/analysis/placebo.py, clustered draws, 100 seeds); plan = gold/plan_flags.plan_text,
period = before / from 2023-04-01. The chance baseline is the placebo: each (issuer, day, P/S) cluster moves to a
random trading day within +-365 days of the real one (excluding +-30), and its window is recomputed there. So:
  (1) share of trades in each window, real vs placebo (a blackout shows up as real << placebo in pre 1-20)
  (2) direction-match edge before material 8-Ks per window (Phase 5c metric), real vs placebo on the same window
Writes results.json, real_cells.csv, placebo_cells.csv, rel_real.csv, rel_placebo.csv and chart.png to --out.

  IW_RUN=full PYTHONPATH=~/iw_pylibs:~/iw_plotlibs spark-submit --master yarn --deploy-mode client \
    --driver-memory 1g --executor-memory 4g --num-executors 4 --py-files config.py,jobs/returns.py,jobs/analysis/placebo.py \
    jobs/analysis/phase5g_earnings.py --out ~/iw_phase5g/earnings
"""
import argparse
import json
import os

import numpy as np
import pandas as pd
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

import config
from placebo import SEEDS, cells, compare, link_table, metrics, placebo_days, trades_table
from returns import calendar

RULE_DATE = "2023-04-01"
PRE, PRE_WIDE, POST = 20, 40, 20
MAX_GAP = 126      # trading days (about two quarters) between consecutive earnings 8-Ks
REL_MAX = 63
WINS = ["pre 1-20", "day 0", "post 1-20", "mid"]
WINS40 = ["pre 1-40", "day 0", "post 1-20", "mid"]
DIMS = ["win", "win40", "plan", "period", "trans_code"]
# selections reported for every metric: name -> {column: value}
SELECTIONS = {"all": {}, "plan": {"plan": "plan"}, "non-plan": {"plan": "non-plan"}}
for _p in ["plan", "non-plan"]:
    for _per in ["before", "after"]:
        SELECTIONS[f"{_p} · {_per}"] = {"plan": _p, "period": _per}
    for _c in ["P", "S"]:
        SELECTIONS[f"{_p} · {_c}"] = {"plan": _p, "trans_code": _c}


def earnings_days(ev, day0):
    """silver_events rows -> distinct (issuer_cik, e_d0) of 8-Ks with item 2.02."""
    return (ev.where((F.col("form") == "8-K")
                     & F.array_contains(F.split(F.coalesce("items", F.lit("")), ","), "2.02"))
            .join(day0.withColumnRenamed("event_date", "filing_date"), "filing_date").where(F.col("d0").isNotNull())
            .select(F.col("cik").alias("issuer_cik"), F.col("d0").alias("e_d0")).distinct())


def earnings_calendar(ed):
    """(issuer_cik, d0, since_last, to_next) for each trading day from an earnings 8-K up to the day before the
    issuer's next one, when the two are at most MAX_GAP trading days apart."""
    w = Window.partitionBy("issuer_cik").orderBy("e_d0")
    return (ed.withColumn("next_e", F.lead("e_d0").over(w))
            .where(F.col("next_e") - F.col("e_d0") <= MAX_GAP)
            .withColumn("d0", F.explode(F.sequence("e_d0", F.col("next_e") - 1)))
            .select("issuer_cik", "d0", (F.col("d0") - F.col("e_d0")).alias("since_last"),
                    (F.col("next_e") - F.col("d0")).alias("to_next")))


def add_windows(df):
    """since_last / to_next (null = no calendar) -> win, win40, rel. Day 0 first, then pre, then post."""
    s, n = F.col("since_last"), F.col("to_next")

    def win(pre):
        return (F.when(s.isNull(), "no calendar").when(s == 0, "day 0").when(n <= pre, f"pre 1-{pre}")
                .when(s <= POST, f"post 1-{POST}").otherwise("mid"))
    rel = F.when(s <= n, F.when(s <= REL_MAX, s)).otherwise(F.when(n <= REL_MAX, -n))
    return df.withColumn("win", win(PRE)).withColumn("win40", win(PRE_WIDE)).withColumn("rel", rel)


def select(df, sel):
    for k, v in sel.items():
        df = df[df[k] == v]
    return df


def shares(real, plac, sel, col, wins):
    """Share of trades (with an earnings calendar) in each window, real vs placebo."""
    def per_seed(df):
        d = select(df, sel)
        d = d[d[col] != "no calendar"]
        t = d.groupby(["seed", col])["n"].sum().unstack(col, fill_value=0).reindex(columns=wins, fill_value=0)
        return t.div(t.sum(axis=1), axis=0), int(d["n"].sum())
    r, n_real = per_seed(real)
    p, _ = per_seed(plac)
    nocal = select(real, sel)
    out = {"n_with_calendar": n_real, "no_calendar_share": float(nocal[nocal[col] == "no calendar"].n.sum() / nocal.n.sum())}
    for w in wins:
        rv, pv = float(r[w].iloc[0]), p[w].to_numpy()
        sd = float(pv.std(ddof=1))
        out[w] = {"real": rv, "placebo_mean": float(pv.mean()), "p2_5": float(np.percentile(pv, 2.5)),
                  "p97_5": float(np.percentile(pv, 97.5)), "sd": sd, "ratio": rv / float(pv.mean()),
                  "z": (rv - float(pv.mean())) / sd if sd > 0 else None}
    return out


def dm_by_window(real, plac, sel, col, wins):
    out = {}
    r, p = select(real, sel), select(plac, sel)
    for w in wins:   # skip cells with no real or no placebo hits (no rate to compare)
        if r[r[col] == w].hits.sum() > 0 and p[p[col] == w].hits.sum() > 0:
            out[w] = compare(metrics(r, col, w), metrics(p, col, w))
    return out


def rel_ratio(rr, rp, sel):
    """Event-time profile: share of trades at each rel, real / placebo mean."""
    r, p = select(rr, sel), select(rp, sel)
    rs = r.groupby("rel")["n"].sum()
    ps = p.groupby(["seed", "rel"])["n"].sum().unstack("rel", fill_value=0)
    ps = ps.div(ps.sum(axis=1), axis=0).mean()
    idx = range(-REL_MAX, REL_MAX + 1)
    return (rs / rs.sum()).reindex(idx, fill_value=0) / ps.reindex(idx)


def chart(res, rr, rp, path, seeds=SEEDS):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    # Reference palette (dataviz skill), validated: plan = slot 1 blue, non-plan = slot 2 orange (as in Phase 5d).
    colors = {"plan": "#2a78d6", "non-plan": "#eb6834"}
    surface, ink, ink2, grid, shade = "#fcfcfb", "#0b0b0b", "#52514e", "#e4e3df", "#efeeea"
    fig, axes = plt.subplots(1, 2, figsize=(9.6, 4.8), dpi=200, sharey=True)
    fig.patch.set_facecolor(surface)
    for ax, per in zip(axes, ["before", "after"]):
        ax.set_facecolor(surface)
        ax.axvspan(-PRE_WIDE - 0.5, -PRE - 0.5, color=shade, alpha=0.5, lw=0)
        ax.axvspan(-PRE - 0.5, -0.5, color=shade, lw=0)
        for kind in ["plan", "non-plan"]:
            s = rel_ratio(rr, rp, {"plan": kind, "period": per}).rolling(5, center=True, min_periods=1).mean()
            pre = res["shares"][f"{kind} · {per}"]["win"]["pre 1-20"]
            ax.plot(s.index, s.to_numpy(), color=colors[kind], linewidth=1.6,
                    label=f"{kind}: {100 * pre['real']:.1f}% of trades in pre 1-20 vs {100 * pre['placebo_mean']:.1f}% by chance")
        ax.axhline(1, color=ink2, linewidth=0.8)
        ax.axvline(0, color=ink2, linewidth=0.8, linestyle=(0, (3, 3)))
        ax.set_title(f"{'Before' if per == 'before' else 'From'} {RULE_DATE}", color=ink, fontsize=10, loc="left")
        ax.set_xlabel("Trading days relative to the nearest earnings 8-K (item 2.02)", color=ink2, fontsize=8.5)
        ax.yaxis.grid(True, color=grid, linewidth=0.6)
        ax.set_axisbelow(True)
        ax.tick_params(colors=ink2, labelsize=8)
        for side in ["top", "right", "left"]:
            ax.spines[side].set_visible(False)
        ax.spines["bottom"].set_color(grid)
        ax.legend(frameon=False, fontsize=7.2, loc="upper left", bbox_to_anchor=(0, -0.16), labelcolor=ink)
    axes[0].set_ylabel("Trading activity vs random dates (1 = chance)", color=ink2, fontsize=8.5)
    fig.suptitle(f"Insider trades around earnings: real vs {seeds} clustered random-date placebos", color=ink,
                 fontsize=11.5, x=0.01, ha="left")
    fig.text(0.01, 0.905, "Shaded: blackout proxy (last 20 trading days before earnings; lighter: days 21-40). "
             "5-day centered average.", color=ink2, fontsize=8)
    fig.tight_layout(rect=(0, 0, 1, 0.9))
    fig.savefig(path, facecolor=surface)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.expanduser("~/iw_phase5g/earnings"))
    ap.add_argument("--seeds", type=int, default=SEEDS)
    a = ap.parse_args()
    out, seeds = a.out, a.seeds
    os.makedirs(out, exist_ok=True)
    spark = (SparkSession.builder.appName("insiderwatch-phase5g-earnings")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    cal, day0, _, _ = calendar(spark)
    n_days = cal.count()

    ecal = earnings_calendar(earnings_days(spark.read.parquet(f"{config.HDFS_SILVER}/silver_events"), day0)).cache()
    flags = spark.read.parquet(f"{config.HDFS_GOLD}/plan_flags").select("accession_number", "trans_sk", "plan_text")
    t = (trades_table(spark, cal, day0, n_days, "cluster")
         .join(flags, ["accession_number", "trans_sk"], "left").fillna(False, ["plan_text"])
         .withColumn("plan", F.when(F.col("plan_text"), "plan").otherwise("non-plan"))
         .withColumn("period", F.when(F.col("trans_date") >= RULE_DATE, "after").otherwise("before"))
         .cache())
    link, _, _ = link_table(spark, day0, t.select("issuer_cik").distinct())
    link = link.cache()
    print(f"trades: {t.count():,} | earnings-calendar rows (issuer, day): {ecal.count():,}")

    real_l = add_windows(t.join(ecal, ["issuer_cik", "d0"], "left").join(link, ["issuer_cik", "d0"], "left")
                         .withColumn("seed", F.lit(-1)))
    real = cells(real_l, "seed", DIMS).toPandas()
    rr = real_l.where(F.col("rel").isNotNull()).groupBy("plan", "period", "trans_code", "rel").agg(F.count("*").alias("n")).toPandas()
    p = add_windows(placebo_days(t, (0, seeds - 1), ["issuer_cik", "trans_code", "plan", "period"])
                    .join(ecal, ["issuer_cik", "d0"], "left").join(link, ["issuer_cik", "d0"], "left")).cache()
    plac = cells(p, "seed", DIMS).toPandas()
    rp = p.where(F.col("rel").isNotNull()).groupBy("seed", "plan", "period", "trans_code", "rel").agg(F.count("*").alias("n")).toPandas()
    spark.stop()

    res = {"source": config.HDFS_GOLD, "rule_date": RULE_DATE, "seeds": seeds, "draw": "cluster",
           "pre": PRE, "pre_wide": PRE_WIDE, "post": POST, "max_gap": MAX_GAP, "shares": {}, "direction_match": {}}
    for name, sel in SELECTIONS.items():
        res["shares"][name] = {"win": shares(real, plac, sel, "win", WINS), "win40": shares(real, plac, sel, "win40", WINS40)}
        res["direction_match"][name] = {"win": dm_by_window(real, plac, sel, "win", WINS),
                                        "win40": dm_by_window(real, plac, sel, "win40", WINS40[:1])}
    with open(f"{out}/results.json", "w") as f:
        json.dump(res, f, indent=1)
    real.to_csv(f"{out}/real_cells.csv", index=False)
    plac.to_csv(f"{out}/placebo_cells.csv", index=False)
    rr.to_csv(f"{out}/rel_real.csv", index=False)
    rp.to_csv(f"{out}/rel_placebo.csv", index=False)
    chart(res, rr, rp, f"{out}/chart.png", seeds)

    print("== share of trades by window (real vs placebo mean, ratio, z); with-calendar trades only")
    for name in SELECTIONS:
        for col, wins in [("win", WINS), ("win40", WINS40[:1])]:
            s = res["shares"][name][col]
            cells_txt = "  ".join(f"{w}: {100 * s[w]['real']:.2f}% vs {100 * s[w]['placebo_mean']:.2f}% "
                                  f"(x{s[w]['ratio']:.2f}, z={s[w]['z'] or float('nan'):+.1f})" for w in wins)
            print(f"{name:18s} {col:5s} n={s['n_with_calendar']:>9,} nocal={100 * s['no_calendar_share']:.1f}%  {cells_txt}")
    print("== direction-match edge by window")
    for name in SELECTIONS:
        for col in ["win", "win40"]:
            for w, v in res["direction_match"][name][col].items():
                d = v["dm_rate"]
                print(f"{name:18s} {w:10s} n={v['n']:>9,} hits={v['hits']:>6,} real={100 * d['real']:.2f}% "
                      f"plac={100 * d['placebo_mean']:.2f}% edge={100 * (d['real'] - d['placebo_mean']):+.2f}pp "
                      f"z={d['z'] if d['z'] is not None else float('nan'):+.1f}")


if __name__ == "__main__":
    main()
