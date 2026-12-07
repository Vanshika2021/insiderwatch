"""Phase 5b: upgraded routine vs opportunistic test on the full run (IW_RUN=full).

Inputs: gold/trade_returns (with ar_ew_k / ar_mm_k from jobs/returns.py), routine_ps (MapReduce labels
keyed owner_cik_P / owner_cik_S, i.e. label_p for purchases and label_s for sales), silver_prices.

1. Calendar-time portfolios (Cohen-Malloy-Pomorski style), 2018-2025: each month, equal-weight the
   distinct stocks bought (sold) last month by opportunistic vs routine insiders (label for the
   trade's code and year), hold one month. Monthly stock return = last close of the month / last
   close of the previous month - 1 (previous close >= $1), minus the equal-weighted market's return
   for that month. Per series: mean, Newey-West (lag 3) t-stat; long-short = opportunistic - routine.
2. Trade-level comparison as in Phase 5a (insider-clustered bootstrap, Mann-Whitney U) on SPY,
   equal-weighted and market-model abnormal returns (winsorized 1/99% in-sample), with label_p/label_s.
Writes results.json, tables.md, monthly.csv and chart.png to --out.

  IW_RUN=full PYTHONPATH=~/iw_pylibs:~/iw_plotlibs spark-submit --master yarn --deploy-mode client \
    --driver-memory 1g --executor-memory 4g --num-executors 4 \
    --py-files config.py,jobs/returns.py,jobs/analysis/replication.py jobs/analysis/replication_5b.py
"""
import argparse
import json
import os

import numpy as np
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import config
import replication as r5a
from returns import calendar, daily_returns, ew_index

YEARS = (2018, 2025)
LABELS = ["routine", "opportunistic"]
HORIZONS = ["ar_20", "ar_60", "ar_ew_20", "ar_ew_60", "ar_mm_20", "ar_mm_60"]
MIN_PRICE = 1.0
NW_LAGS = 3
WINSOR = (0.01, 0.99)


def newey_west_t(x, lags=NW_LAGS):
    """t-stat of the mean of x with a Newey-West (Bartlett) long-run variance."""
    x = np.asarray(x, dtype=float)
    t = len(x)
    e = x - x.mean()
    s = e @ e / t
    for lag in range(1, lags + 1):
        s += 2 * (1 - lag / (lags + 1)) * (e[lag:] @ e[:-lag]) / t
    return float(x.mean() / np.sqrt(s / t))


def labels_ps(spark):
    r = spark.read.option("sep", "\t").csv(f"{config.HDFS_ROUTINE}_ps").toDF("key", "year", "label", "months")
    return r.select(F.split("key", "_")[0].cast("long").alias("owner_cik"), F.split("key", "_")[1].alias("trans_code"),
                    F.col("year").cast("int").alias("year"), "label")


def monthly_excess(spark, cal):
    """(ticker, month, excess): month return minus the equal-weighted market's, previous close >= $1."""
    _, _, _, px = calendar(spark)
    ew = ew_index(spark, daily_returns(px), cal)
    p = spark.read.parquet(f"{config.HDFS_SILVER}/silver_prices").withColumn("month", F.trunc("date", "month"))
    last = p.groupBy("ticker", "month").agg(F.max_by("close", "date").alias("close"))
    mkt = (cal.join(ew, "idx").withColumn("month", F.trunc("date", "month"))
           .groupBy("month").agg(F.max_by("ew", "date").alias("ew")))
    prev = lambda df, c: df.select(*[x for x in df.columns if x not in ("month", c)],
                                   F.add_months("month", 1).alias("month"), F.col(c).alias(f"prev_{c}"))
    mkt = mkt.join(prev(mkt, "ew"), "month").select("month", (F.col("ew") / F.col("prev_ew") - 1).alias("mkt_ret"))
    return (last.join(prev(last, "close"), ["ticker", "month"])
            .where(F.col("prev_close") >= MIN_PRICE)
            .select("ticker", "month", (F.col("close") / F.col("prev_close") - 1).alias("ret"))
            .join(F.broadcast(mkt), "month")
            .select("ticker", "month", "ret", (F.col("ret") - F.col("mkt_ret")).alias("excess"), "mkt_ret"))


def portfolios(spark, trades, mex):
    """Monthly equal-weighted excess return per (code, label), holding month = formation month + 1."""
    held = (trades.where(F.col("label").isin(LABELS))
            .select("ticker", "trans_code", "label", F.add_months(F.trunc("trans_date", "month"), 1).alias("month"))
            .distinct())
    lo, hi = f"{YEARS[0]}-02-01", f"{YEARS[1]}-12-01"  # formation Jan 2018 .. Nov 2025
    m = (held.join(mex, ["ticker", "month"]).where(F.col("month").between(lo, hi))
         .groupBy("month", "trans_code", "label").agg(F.mean("excess").alias("ret"), F.count("*").alias("n_stocks"))
         .toPandas())
    m["month"] = pd.to_datetime(m["month"])
    return m


def summarize(m):
    out = {}
    wide = m.pivot_table(index="month", columns=["trans_code", "label"], values="ret")
    n = m.pivot_table(index="month", columns=["trans_code", "label"], values="n_stocks")
    for code in ["P", "S"]:
        for lab in LABELS:
            x = wide[(code, lab)].dropna()
            out[f"{code}_{lab}"] = {"months": len(x), "mean": float(x.mean()), "t_nw": newey_west_t(x),
                                    "avg_stocks": float(n[(code, lab)].mean())}
        ls = (wide[(code, "opportunistic")] - wide[(code, "routine")]).dropna()
        out[f"{code}_ls"] = {"months": len(ls), "mean": float(ls.mean()), "t_nw": newey_west_t(ls),
                             "hit_rate": float((ls > 0).mean())}
    return out, wide


def chart(wide, path):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    # Reference palette (dataviz skill), validated: P = slot 1 blue, S = slot 2 orange.
    colors = {"P": "#2a78d6", "S": "#eb6834"}
    names = {"P": "Purchases", "S": "Sales"}
    surface, ink, ink2, grid = "#fcfcfb", "#0b0b0b", "#52514e", "#e4e3df"
    fig, ax = plt.subplots(figsize=(7.6, 4.4), dpi=200)
    fig.patch.set_facecolor(surface)
    ax.set_facecolor(surface)
    ends = []
    for code in ["P", "S"]:
        ls = (wide[(code, "opportunistic")] - wide[(code, "routine")]).fillna(0)
        cum = 100 * ls.cumsum()
        ax.plot(cum.index, cum.values, color=colors[code], linewidth=2, label=f"{names[code]}: opportunistic − routine")
        ends.append((cum.index[-1], cum.values[-1], code))
    for x, y, code in ends:
        ax.annotate(f"{names[code]} {y:+.1f}%", (x, y), xytext=(6, 0), textcoords="offset points",
                    va="center", fontsize=8.5, color=ink)
    ax.axhline(0, color=ink2, linewidth=0.8)
    ax.set_ylabel("Cumulative monthly long-short return (%)", color=ink2, fontsize=9)
    ax.tick_params(colors=ink2, labelsize=8.5)
    ax.yaxis.grid(True, color=grid, linewidth=0.6)
    for side in ["top", "right", "left"]:
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(grid)
    import matplotlib.dates as mdates
    lo, hi = ax.get_xlim()
    ax.set_xlim(right=hi + 0.12 * (hi - lo))  # room for the end labels
    ax.set_xticks([mdates.datestr2num(f"{y}-01-01") for y in range(YEARS[0], YEARS[1] + 2)])
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
    ax.set_title("Opportunistic minus routine insider portfolios, 2018–2025", color=ink, fontsize=11.5, loc="left", pad=40)
    ax.text(0, 1.10, "Equal-weighted, 1-month hold, returns vs equal-weighted market; cumulative sum of monthly spreads",
            transform=ax.transAxes, color=ink2, fontsize=8.5)
    ax.legend(frameon=False, fontsize=9, loc="lower left", bbox_to_anchor=(0, 1.0), ncol=2, labelcolor=ink,
              handlelength=1.6, borderaxespad=0.2)
    fig.tight_layout()
    fig.savefig(path, facecolor=surface)


def md_portfolios(s):
    lines = ["### Calendar-time portfolios (monthly, vs equal-weighted market)", "",
             "| P/S | Portfolio | Months | Avg stocks | Mean monthly excess return | NW t (lag 3) |", "|---|---|---:|---:|---:|---:|"]
    for code in ["P", "S"]:
        for lab in LABELS:
            x = s[f"{code}_{lab}"]
            lines.append(f"| {code} | {lab} | {x['months']} | {x['avg_stocks']:.0f} | {100 * x['mean']:+.2f}% | {x['t_nw']:.2f} |")
        x = s[f"{code}_ls"]
        lines.append(f"| {code} | **opportunistic − routine** | {x['months']} | – | **{100 * x['mean']:+.2f}%** | **{x['t_nw']:.2f}** |")
    return "\n".join(lines) + "\n"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.expanduser("~/iw_phase5b"))
    out = ap.parse_args().out
    os.makedirs(out, exist_ok=True)
    spark = (SparkSession.builder.appName("insiderwatch-phase5b")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    cal, _, _, _ = calendar(spark)

    lab = labels_ps(spark)
    trades = (spark.read.parquet(f"{config.HDFS_GOLD}/trade_returns")
              .where(~F.col("price_flag").isin("price_outlier", "value_outlier"))
              .withColumn("year", F.year("trans_date"))
              .join(lab, ["owner_cik", "trans_code", "year"], "left")
              .fillna("insufficient_history", ["label"])).cache()
    print("labels on 2018-2025 trades:")
    trades.where(F.col("year").between(*YEARS)).groupBy("trans_code", "label").count().orderBy("trans_code", "label").show()

    # 1. calendar-time portfolios
    m = portfolios(spark, trades, monthly_excess(spark, cal))
    port, wide = summarize(m)
    m.sort_values(["month", "trans_code", "label"]).to_csv(f"{out}/monthly.csv", index=False)

    # 2. trade level, same method as Phase 5a with the new benchmarks and per-code labels
    df = (trades.where(F.col("year").between(*YEARS) & F.col("label").isin(LABELS))
          .select("owner_cik", "owner_role", "trans_code", "year", "label", "aff_10b5_1", *HORIZONS).toPandas())
    spark.stop()
    for c in HORIZONS:
        lo, hi = df[c].quantile(list(WINSOR))
        df[c] = df[c].clip(lo, hi)
    print(f"trade-level rows: {len(df):,} | insiders: {df.owner_cik.nunique():,}")
    rng = np.random.default_rng(r5a.SEED)
    trade_rows = r5a.table(df, rng, horizons=HORIZONS)

    res = {"source": config.HDFS_GOLD, "years": YEARS, "portfolios": port, "trade_level": trade_rows,
           "trade_rows": len(df), "label_counts": df.groupby(["trans_code", "label"]).size().to_dict().__repr__()}
    with open(f"{out}/results.json", "w") as f:
        json.dump(res, f, indent=1, default=str)
    with open(f"{out}/tables.md", "w") as f:
        f.write(md_portfolios(port))
        f.write("\n" + r5a.md(trade_rows, "Trade level: opportunistic − routine, separate labels (label_p / label_s)"))
    chart(wide, f"{out}/chart.png")
    print(open(f"{out}/tables.md").read())


if __name__ == "__main__":
    main()
