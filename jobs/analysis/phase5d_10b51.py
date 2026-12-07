"""Phase 5d Part A: insider timing for 10b5-1 plan vs non-plan trades, before vs after 2023-04-01.

Same placebo test as Phase 5c (jobs/analysis/placebo.py), clustered draws (all trades of one issuer, day and
P/S move together), 100 seeds. Plan flag = gold/plan_flags.plan_text (footnote / remarks mention of 10b5-1,
available in both periods; see jobs/analysis/plan_flags.py). Period by trans_date: before / after 2023-04-01,
when the amended Rule 10b5-1 (cooling-off periods) and the Form 4 checkbox took effect.
Cross-check for the after period: the checkbox itself (aff_10b5_1 true / false).
Writes results.json, real_cells.csv, placebo_cells.csv and chart.png to --out.

  IW_RUN=full PYTHONPATH=~/iw_pylibs:~/iw_plotlibs spark-submit --master yarn --deploy-mode client \
    --driver-memory 1g --executor-memory 4g --num-executors 4 --py-files config.py,jobs/returns.py,jobs/analysis/placebo.py \
    jobs/analysis/phase5d_10b51.py --out ~/iw_phase5d
"""
import argparse
import json
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import config
from placebo import SEEDS, cells, compare, link_table, metrics, placebo_days, trades_table
from returns import calendar

RULE_DATE = "2023-04-01"
GROUPS = ["plan · before", "non-plan · before", "plan · after", "non-plan · after"]
BOX = ["checkbox plan · after", "checkbox non-plan · after"]
DIMS = ["group", "box", "trans_code"]


def chart(res, path):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    # Reference palette (dataviz skill), validated: plan = slot 1 blue, non-plan = slot 2 orange.
    colors = {"plan": "#2a78d6", "non-plan": "#eb6834"}
    surface, ink, ink2, grid = "#fcfcfb", "#0b0b0b", "#52514e", "#e4e3df"
    fig, ax = plt.subplots(figsize=(7.2, 4.4), dpi=200)
    fig.patch.set_facecolor(surface)
    ax.set_facecolor(surface)
    width, x0 = 0.36, {"before": 0, "after": 1}
    for kind, off in [("plan", -width / 2 - 0.01), ("non-plan", width / 2 + 0.01)]:
        for period in ["before", "after"]:
            g = res["groups"][f"{kind} · {period}"]["dm_rate"]
            edge, half = 100 * (g["real"] - g["placebo_mean"]), 100 * 1.96 * g["sd"]
            x = x0[period] + off
            ax.bar(x, edge, width, color=colors[kind], label=kind if period == "before" else None, zorder=2)
            ax.errorbar(x, edge, yerr=half, color=ink2, elinewidth=1, capsize=3, zorder=3)
            n = res["groups"][f"{kind} · {period}"]["n"]
            ax.annotate(f"{edge:+.1f} pp\nn={n:,}", (x, max(edge + half, 0)), xytext=(0, 4), textcoords="offset points",
                        ha="center", va="bottom", fontsize=7.8, color=ink)
    ax.axhline(0, color=ink2, linewidth=0.8)
    ax.set_xticks([0, 1], [f"Before {RULE_DATE}", f"From {RULE_DATE}"], color=ink, fontsize=9)
    ax.tick_params(axis="x", length=0)
    ax.tick_params(colors=ink2, labelsize=8.5)
    ax.set_ylabel("Direction-match edge over placebo (pp)", color=ink2, fontsize=9)
    ax.yaxis.grid(True, color=grid, linewidth=0.6)
    ax.set_axisbelow(True)
    for side in ["top", "right", "left"]:
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(grid)
    lo, hi = ax.get_ylim()
    ax.set_ylim(min(lo, 0), hi + 0.18 * (hi - min(lo, 0)))
    ax.set_title("10b5-1 plan vs non-plan trades: timing edge before material 8-Ks", color=ink, fontsize=11.5,
                 loc="left", pad=30)
    ax.text(0, 1.04, "Real minus mean of 100 clustered placebos; whiskers = ±1.96 placebo SD; plan flag from footnotes",
            transform=ax.transAxes, color=ink2, fontsize=8.2)
    ax.legend(frameon=False, fontsize=9, loc="upper right", labelcolor=ink)
    fig.tight_layout()
    fig.savefig(path, facecolor=surface)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.expanduser("~/iw_phase5d"))
    out = ap.parse_args().out
    os.makedirs(out, exist_ok=True)
    spark = (SparkSession.builder.appName("insiderwatch-phase5d-10b51")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    cal, day0, _, _ = calendar(spark)
    n_days = cal.count()

    flags = spark.read.parquet(f"{config.HDFS_GOLD}/plan_flags").select("accession_number", "trans_sk", "plan_text")
    after = F.col("trans_date") >= RULE_DATE
    period = F.when(after, "after").otherwise("before")
    t = (trades_table(spark, cal, day0, n_days, "cluster")
         .join(flags, ["accession_number", "trans_sk"], "left").fillna(False, ["plan_text"])
         .withColumn("group", F.concat(F.when(F.col("plan_text"), "plan").otherwise("non-plan"), F.lit(" · "), period))
         .withColumn("box", F.when(after & (F.col("aff") == "true"), BOX[0]).when(after & (F.col("aff") == "false"), BOX[1]))
         .cache())
    link, _, (wlo, whi) = link_table(spark, day0, t.select("issuer_cik").distinct())
    link = link.cache()
    print(f"trades: {t.count():,} | ar_5 winsorized to [{wlo:.4f}, {whi:.4f}]")
    t.groupBy("group", "box", "trans_code").count().orderBy("group", "box", "trans_code").show()

    real = cells(t.join(link, ["issuer_cik", "d0"], "left").withColumn("seed", F.lit(-1)), "seed", DIMS).toPandas()
    p = placebo_days(t, (0, SEEDS - 1), ["issuer_cik", *DIMS])
    plac = cells(p.join(link, ["issuer_cik", "d0"], "left"), "seed", DIMS).toPandas()
    spark.stop()

    for df in (real, plac):
        df["group_code"] = df["group"] + " · " + df["trans_code"]
        df["box_code"] = df["box"] + " · " + df["trans_code"]
    res = {"source": config.HDFS_GOLD, "rule_date": RULE_DATE, "seeds": SEEDS, "draw": "cluster",
           "groups": {g: compare(metrics(real, "group", g), metrics(plac, "group", g)) for g in GROUPS},
           "groups_by_code": {}, "checkbox": {}}
    for g in GROUPS:
        for c in ["P", "S"]:
            k = f"{g} · {c}"
            if (real["group_code"] == k).any():
                res["groups_by_code"][k] = compare(metrics(real, "group_code", k), metrics(plac, "group_code", k))
    for b in BOX:
        res["checkbox"][b] = compare(metrics(real, "box", b), metrics(plac, "box", b))
        for c in ["P", "S"]:
            k = f"{b} · {c}"
            if (real["box_code"] == k).any():
                res["checkbox"][k] = compare(metrics(real, "box_code", k), metrics(plac, "box_code", k))
    with open(f"{out}/results.json", "w") as f:
        json.dump(res, f, indent=1)
    real.to_csv(f"{out}/real_cells.csv", index=False)
    plac.to_csv(f"{out}/placebo_cells.csv", index=False)
    chart(res, f"{out}/chart.png")
    for name, sec in [("groups", res["groups"]), ("by code", res["groups_by_code"]), ("checkbox", res["checkbox"])]:
        print(f"== {name}")
        for k, v in sec.items():
            d = v["dm_rate"]
            print(f"{k:34s} n={v['n']:>9,} hits={v['hits']:>7,} real={100 * d['real']:.2f}% "
                  f"plac={100 * d['placebo_mean']:.2f}% edge={100 * (d['real'] - d['placebo_mean']):+.2f}pp z={(d['z'] if d['z'] is not None else float('nan')):+.1f}")


if __name__ == "__main__":
    main()
