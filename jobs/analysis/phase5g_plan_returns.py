"""Phase 5g Part B: 10b5-1 plan vs non-plan trades before / from 2023-04-01: post-trade returns and an
issuer-weighted timing test.

Plan = gold/plan_flags.plan_text (footnote / REMARKS, both periods, as in Phase 5d). The after-period plan trades
are split by the adoption (or latest amendment) date in gold/plan_age: new-rule (on or after 2023-02-27, when
the amended Rule 10b5-1 and its cooling-off periods started to apply to new plans), grandfathered (before),
undated (no date parsed).

1. Returns: gold/trade_returns, trans_date 2015-2025 (price/value outliers excluded), ar_k vs SPY, the
   equal-weighted index and the market model (k = 20, 60), winsorized at 1/99% over the sample. Per P/S:
   trade-weighted mean (and median) per group; plan - non-plan per period and the difference-in-differences
   (plan - non-plan, after) - (plan - non-plan, before). 95% CIs from a bootstrap that resamples insiders jointly
   across groups (all of an insider's trades in every group move together), so the contrasts are honest.
   An informed sale is followed by a *lower* return, an informed purchase by a higher one.
2. Timing (Phase 5d test, issuer-weighted as its next step asked): clustered placebo, 100 seeds
   (jobs/analysis/placebo.py); trade-weighted edge per group and P/S; issuer-weighted edge and paired issuer edge
   with an issuer bootstrap (jobs/analysis/phase5e_plan_age.py); and a joint issuer bootstrap of the paired-edge
   difference-in-differences.
Writes results.json, returns_insider_cells.csv, real_cells.csv, placebo_cells.csv, issuer_cells_*.csv and
chart.png to --out.

  IW_RUN=full PYTHONPATH=~/iw_pylibs:~/iw_plotlibs spark-submit --master yarn --deploy-mode client \
    --driver-memory 1g --executor-memory 4g --num-executors 4 \
    --py-files config.py,jobs/returns.py,jobs/analysis/placebo.py,jobs/analysis/phase5e_plan_age.py \
    jobs/analysis/phase5g_plan_returns.py --out ~/iw_phase5g/plan
"""
import argparse
import json
import os

import numpy as np
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import config
from phase5e_plan_age import issuer_hits, issuer_stats
from placebo import SEEDS, cells, compare, link_table, metrics, placebo_days, trades_table
from returns import calendar

RULE_DATE, NEW_RULE_DATE = "2023-04-01", "2023-02-27"
YEARS = (2015, 2025)
HORIZONS = ["ar_20", "ar_60", "ar_ew_20", "ar_ew_60", "ar_mm_20", "ar_mm_60"]
WINSOR = (0.01, 0.99)
BOOT, BATCH, SEED = 1000, 50, 42
GROUPS = ["plan · before", "non-plan · before", "plan · after", "non-plan · after"]
SUBS = ["plan · after · new-rule", "plan · after · grandfathered", "plan · after · undated"]
CELLS = GROUPS + SUBS
CONTRASTS = {   # name -> (+cells, -cells)
    "plan - non-plan, before": (["plan · before"], ["non-plan · before"]),
    "plan - non-plan, after": (["plan · after"], ["non-plan · after"]),
    "diff-in-diff": (["plan · after", "non-plan · before"], ["non-plan · after", "plan · before"]),
    "plan: after - before": (["plan · after"], ["plan · before"]),
    "non-plan: after - before": (["non-plan · after"], ["non-plan · before"]),
    **{f"{s.split(' · ')[-1]} plan - non-plan, after": ([s], ["non-plan · after"]) for s in SUBS},
}


def plan_bucket(df):
    """plan_text, plan_adopt_date, trans_date -> group (GROUPS) and bucket (finest cell: SUBS for after-period
    plan trades, else the group)."""
    after = F.col("trans_date") >= RULE_DATE
    plan = F.coalesce(F.col("plan_text"), F.lit(False))
    group = F.concat(F.when(plan, "plan").otherwise("non-plan"), F.lit(" · "), F.when(after, "after").otherwise("before"))
    adopt = F.col("plan_adopt_date")
    sub = F.when(plan & after, F.when(adopt.isNull(), SUBS[2]).when(adopt >= NEW_RULE_DATE, SUBS[0]).otherwise(SUBS[1]))
    return df.withColumn("group", group).withColumn("bucket", F.coalesce(sub, group))


def group_of(bucket):
    return "plan · after" if bucket in SUBS else bucket


def with_groups(df):
    """Rows keyed by bucket -> the same rows keyed by cell, for every cell in CELLS they belong to (a sub-bucket row
    counts in its sub cell and in 'plan · after')."""
    g = df.assign(cell=df.bucket.map(group_of))
    s = df[df.bucket.isin(SUBS)].assign(cell=lambda d: d.bucket)
    return pd.concat([g, s], ignore_index=True)


def joint_boot(units, cells, num, den, rng, b=BOOT):
    """Ratio estimates sum(num) / sum(den) per cell and a (b, n_cells) bootstrap that resamples units (insiders or
    issuers) with replacement, the same draw for every cell. units, cells, num, den: equal-length arrays."""
    uid, ui = np.unique(units, return_inverse=True)
    names = list(dict.fromkeys(cells))
    ci = pd.Index(names).get_indexer(cells)
    k, c = len(uid), len(names)
    num_m, den_m = np.zeros((k, c)), np.zeros((k, c))
    np.add.at(num_m, (ui, ci), np.nan_to_num(num))   # an all-missing cell sums to null, with den 0
    np.add.at(den_m, (ui, ci), den)
    with np.errstate(invalid="ignore", divide="ignore"):
        est = num_m.sum(0) / den_m.sum(0)
        out = np.empty((b, c))
        for i in range(0, b, BATCH):
            m = min(BATCH, b - i)
            w = np.stack([np.bincount(rng.integers(0, k, k), minlength=k) for _ in range(m)]).astype(float)
            out[i:i + m] = (w @ num_m) / (w @ den_m)
    return names, est, out


def contrasts(names, est, boot, defs=CONTRASTS):
    ix = {n: i for i, n in enumerate(names)}
    out = {}
    for name, (plus, minus) in defs.items():
        if not all(c in ix for c in plus + minus):
            continue
        e = sum(est[ix[c]] for c in plus) - sum(est[ix[c]] for c in minus)
        d = sum(boot[:, ix[c]] for c in plus) - sum(boot[:, ix[c]] for c in minus)
        out[name] = {"est": float(e), "ci": [float(np.nanpercentile(d, 2.5)), float(np.nanpercentile(d, 97.5))]}
    return out


def winsor(col, lo, hi):
    """Clip to [lo, hi], keeping nulls null (greatest/least skip nulls, so a bare clip would turn a missing return
    into lo)."""
    c = F.col(col)
    return F.when(c.isNotNull(), F.least(F.greatest(c, F.lit(lo)), F.lit(hi)))


def returns_part(spark, rng):
    flags = spark.read.parquet(f"{config.HDFS_GOLD}/plan_flags").select("accession_number", "trans_sk", "plan_text")
    age = spark.read.parquet(f"{config.HDFS_GOLD}/plan_age").select("accession_number", "trans_sk", "plan_adopt_date")
    tr = (spark.read.parquet(f"{config.HDFS_GOLD}/trade_returns")
          .where(~F.col("price_flag").isin("price_outlier", "value_outlier"))
          .where(F.year("trans_date").between(*YEARS))
          .join(flags, ["accession_number", "trans_sk"], "left").join(age, ["accession_number", "trans_sk"], "left"))
    tr = plan_bucket(tr).cache()
    bounds = {h: tr.approxQuantile(h, list(WINSOR), 0.0001) for h in HORIZONS}
    tr = tr.select("owner_cik", "trans_code", "group", "bucket",
                   *[winsor(h, lo, hi).alias(h) for h, (lo, hi) in bounds.items()])
    agg = (tr.groupBy("owner_cik", "trans_code", "bucket")
           .agg(*[F.count(h).alias(f"n_{h}") for h in HORIZONS], *[F.sum(h).alias(f"s_{h}") for h in HORIZONS])
           .toPandas())
    med = {}
    for key in ["group", "bucket"]:
        for r in (tr.groupBy("trans_code", key)
                  .agg(*[F.percentile_approx(h, 0.5, 10000).alias(h) for h in HORIZONS]).collect()):
            med[(r.trans_code, r[key])] = {h: r[h] for h in HORIZONS}
    counts = tr.groupBy("trans_code", "bucket").agg(F.count("*").alias("n"),
                                                    F.countDistinct("owner_cik").alias("insiders")).toPandas()

    rows = with_groups(agg)
    res = {"winsor_bounds": bounds, "counts": counts.to_dict("records"), "by_code": {}}
    for code in ["P", "S"]:
        d = rows[rows.trans_code == code]
        res["by_code"][code] = {}
        for h in HORIZONS:
            names, est, boot = joint_boot(d.owner_cik.to_numpy(), d.cell.tolist(), d[f"s_{h}"].to_numpy(),
                                          d[f"n_{h}"].to_numpy(), rng)
            cell = {}
            for i, n in enumerate(names):
                sub = d[d.cell == n]
                cell[n] = {"n": int(sub[f"n_{h}"].sum()), "insiders": int((sub[f"n_{h}"] > 0).sum()),
                           "mean": float(est[i]), "mean_ci": [float(np.nanpercentile(boot[:, i], 2.5)),
                                                              float(np.nanpercentile(boot[:, i], 97.5))],
                           "median": med.get((code, n), {}).get(h)}
            res["by_code"][code][h] = {"cells": cell, "contrasts": contrasts(names, est, boot)}
    return res, agg


def issuer_did(ri, pi, rng, b=BOOT):
    """Paired issuer edge per cell (issuer's real direction-match rate - its pooled placebo rate, mean over issuers)
    with the issuers resampled jointly across cells, and the CONTRASTS on it."""
    r = ri.groupby(["cell", "issuer_cik"])[["hits", "dm"]].sum()
    p = pi.groupby(["cell", "issuer_cik"])[["hits", "dm"]].sum()
    e = (r.dm / r.hits - p.dm / p.hits).dropna().reset_index(name="e")
    names, est, boot = joint_boot(e.issuer_cik.to_numpy(), e.cell.tolist(), e.e.to_numpy(), np.ones(len(e)), rng, b)
    return {"cells": {n: {"est": float(est[i]), "ci": [float(np.nanpercentile(boot[:, i], 2.5)),
                                                       float(np.nanpercentile(boot[:, i], 97.5))]}
                      for i, n in enumerate(names)},
            "contrasts": contrasts(names, est, boot)}


def timing_part(spark, rng, seeds):
    cal, day0, _, _ = calendar(spark)
    n_days = cal.count()
    flags = spark.read.parquet(f"{config.HDFS_GOLD}/plan_flags").select("accession_number", "trans_sk", "plan_text")
    age = spark.read.parquet(f"{config.HDFS_GOLD}/plan_age").select("accession_number", "trans_sk", "plan_adopt_date")
    t = plan_bucket(trades_table(spark, cal, day0, n_days, "cluster")
                    .join(flags, ["accession_number", "trans_sk"], "left")
                    .join(age, ["accession_number", "trans_sk"], "left")).cache()
    link, _, _ = link_table(spark, day0, t.select("issuer_cik").distinct())
    link = link.cache()
    dims = ["bucket", "trans_code"]
    real_l = t.join(link, ["issuer_cik", "d0"], "left").withColumn("seed", F.lit(-1))
    real = cells(real_l, "seed", dims).toPandas()
    ri = issuer_hits(real_l, "seed").toPandas()
    p = placebo_days(t, (0, seeds - 1), ["issuer_cik", *dims]).join(link, ["issuer_cik", "d0"], "left").cache()
    plac = cells(p, "seed", dims).toPandas()
    pi = issuer_hits(p, "seed").toPandas()

    real, plac, ri, pi = (with_groups(x) for x in (real, plac, ri, pi))
    for x in (real, plac):
        x["cell_code"] = x.cell + " · " + x.trans_code
    # issuer_stats reads the cell from a 'bucket' column
    rib, pib = (x.drop(columns="bucket").rename(columns={"cell": "bucket"})
                .groupby(["seed", "bucket", "issuer_cik"], as_index=False)[["hits", "dm"]].sum() for x in (ri, pi))
    res = {"trade_weighted": {}, "issuer": {}}
    for c in CELLS:
        if real[real.cell == c].hits.sum() == 0:
            continue
        res["trade_weighted"][c] = compare(metrics(real, "cell", c), metrics(plac, "cell", c))
        for code in ["P", "S"]:
            k = f"{c} · {code}"
            if real[real.cell_code == k].hits.sum() > 0:
                res["trade_weighted"][k] = compare(metrics(real, "cell_code", k), metrics(plac, "cell_code", k))
        res["issuer"][c] = issuer_stats(rib, pib, c, rng)
    res["issuer_did"] = issuer_did(ri, pi, rng)
    return res, real, plac, ri, pi


def chart(res, path):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    # Reference palette (dataviz skill), validated: plan = slot 1 blue, non-plan = slot 2 orange (as in Phase 5d).
    colors = {"plan": "#2a78d6", "non-plan": "#eb6834"}
    surface, ink, ink2, grid = "#fcfcfb", "#0b0b0b", "#52514e", "#e4e3df"
    panels = [("S", "ar_60", "Sales: 60-day abnormal return vs SPY\n(lower = better-timed sale)"),
              ("P", "ar_60", "Purchases: 60-day abnormal return vs SPY\n(higher = better-timed buy)")]
    fig, axes = plt.subplots(1, 3, figsize=(12.4, 4.2), dpi=200)
    fig.patch.set_facecolor(surface)
    for ax in axes:
        ax.set_facecolor(surface)
        for side in ["top", "right", "left"]:
            ax.spines[side].set_visible(False)
        ax.spines["bottom"].set_color(grid)
        ax.tick_params(colors=ink2, labelsize=8)
        ax.yaxis.grid(True, color=grid, linewidth=0.6)
        ax.set_axisbelow(True)
        ax.axhline(0, color=ink2, linewidth=0.8)

    def bars(ax, values, title, ylabel):
        width = 0.36
        for kind, off in [("plan", -width / 2 - 0.01), ("non-plan", width / 2 + 0.01)]:
            for x, per in enumerate(["before", "after"]):
                v, lo, hi = values[f"{kind} · {per}"]
                ax.bar(x + off, v, width, color=colors[kind], label=kind if per == "before" else None, zorder=2)
                ax.errorbar(x + off, v, yerr=[[v - lo], [hi - v]], color=ink2, elinewidth=1, capsize=3, zorder=3)
                ax.annotate(f"{v:+.1f}", (x + off, max(hi, 0)), xytext=(0, 3), textcoords="offset points",
                            ha="center", va="bottom", fontsize=7.5, color=ink)
        ax.set_xticks([0, 1], [f"Before {RULE_DATE}", f"From {RULE_DATE}"], color=ink, fontsize=8.5)
        ax.tick_params(axis="x", length=0)
        ax.set_title(title, color=ink, fontsize=9, loc="left")
        ax.set_ylabel(ylabel, color=ink2, fontsize=8.5)
        ax.legend(frameon=False, fontsize=8, labelcolor=ink)

    for ax, (code, h, title) in zip(axes[:2], panels):
        c = res["returns"]["by_code"][code][h]["cells"]
        bars(ax, {g: (100 * c[g]["mean"], 100 * c[g]["mean_ci"][0], 100 * c[g]["mean_ci"][1]) for g in GROUPS},
             title, "Mean, % (insider-bootstrap 95% CI)")
    ic = res["timing"]["issuer_did"]["cells"]
    bars(axes[2], {g: (100 * ic[g]["est"], 100 * ic[g]["ci"][0], 100 * ic[g]["ci"][1]) for g in GROUPS},
         "Timing before material 8-Ks:\nissuer-weighted direction-match edge over placebo", "Paired issuer edge, pp (issuer bootstrap)")
    fig.suptitle("10b5-1 plan vs non-plan trades before and after the 2023 rule (plan flag from Form 4 footnotes)",
                 color=ink, fontsize=11.5, x=0.01, ha="left")
    fig.tight_layout(rect=(0, 0, 1, 0.94))
    fig.savefig(path, facecolor=surface)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.expanduser("~/iw_phase5g/plan"))
    ap.add_argument("--seeds", type=int, default=SEEDS)
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    spark = (SparkSession.builder.appName("insiderwatch-phase5g-plan")
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    rng = np.random.default_rng(SEED)
    ret, agg = returns_part(spark, rng)
    tim, real, plac, ri, pi = timing_part(spark, rng, a.seeds)
    spark.stop()

    res = {"source": config.HDFS_GOLD, "rule_date": RULE_DATE, "new_rule_date": NEW_RULE_DATE, "years": YEARS,
           "seeds": a.seeds, "boot": BOOT, "returns": ret, "timing": tim}
    with open(f"{a.out}/results.json", "w") as f:
        json.dump(res, f, indent=1, default=str)
    agg.to_csv(f"{a.out}/returns_insider_cells.csv", index=False)
    real.to_csv(f"{a.out}/real_cells.csv", index=False)
    plac.to_csv(f"{a.out}/placebo_cells.csv", index=False)
    ri.to_csv(f"{a.out}/issuer_cells_real.csv", index=False)
    pi.to_csv(f"{a.out}/issuer_cells_placebo.csv", index=False)
    chart(res, f"{a.out}/chart.png")

    pct = lambda x: f"{100 * x:+.2f}" if x is not None and np.isfinite(x) else "n/a"
    print("== returns (mean %, insider-bootstrap CI)")
    for code in ["P", "S"]:
        for h in HORIZONS:
            r = ret["by_code"][code][h]
            cs = "  ".join(f"{n}: {pct(v['mean'])} (n={v['n']:,})" for n, v in r["cells"].items())
            print(f"{code} {h:9s} {cs}")
            for n, v in r["contrasts"].items():
                print(f"    {n:42s} {pct(v['est'])} [{pct(v['ci'][0])}, {pct(v['ci'][1])}]")
    print("== timing: trade-weighted and issuer-weighted direction-match edge")
    for c, v in tim["trade_weighted"].items():
        d = v["dm_rate"]
        i = tim["issuer"].get(c, {})
        extra = (f" | issuers={i['issuers_with_hits']:,} top1={100 * (i['top1_share'] or 0):.0f}% paired={pct(i['paired_edge'])} "
                 f"[{pct(i['paired_ci'][0])}, {pct(i['paired_ci'][1])}]") if i else ""
        print(f"{c:36s} n={v['n']:>9,} hits={v['hits']:>6,} edge={pct(d['real'] - d['placebo_mean'])}pp "
              f"z={d['z'] if d['z'] is not None else float('nan'):+.1f}{extra}")
    print("== issuer-weighted paired edge, joint issuer bootstrap")
    for n, v in tim["issuer_did"]["contrasts"].items():
        print(f"    {n:42s} {pct(v['est'])} [{pct(v['ci'][0])}, {pct(v['ci'][1])}]")


if __name__ == "__main__":
    main()
