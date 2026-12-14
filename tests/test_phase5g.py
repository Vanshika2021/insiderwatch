"""jobs/analysis/phase5g_earnings.py and phase5g_plan_returns.py: earnings calendar, blackout windows,
plan groups and the joint (insider / issuer) bootstrap."""
import datetime as dt

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("pyspark")

import phase5g_earnings as ge  # noqa: E402
import phase5g_plan_returns as gp  # noqa: E402

D = dt.date
EV = "cik long, form string, filing_date date, items string"


def day0_table(spark):
    # 2024-01-01 (Mon) .. 2024-01-31; weekdays are trading days, idx 0..22; weekends map to the next Monday
    rows, idx, d = [], 0, D(2024, 1, 1)
    while d <= D(2024, 1, 31):
        if d.weekday() < 5:
            rows.append((d, idx))
            idx += 1
        else:
            rows.append((d, idx))       # next trading day's idx (not yet incremented)
        d += dt.timedelta(days=1)
    return spark.createDataFrame(rows, "event_date date, d0 int")


def test_earnings_days_keep_202_on_form_8k_only(spark):
    ev = spark.createDataFrame([
        (1, "8-K", D(2024, 1, 2), "2.02,9.01"),     # idx 1
        (1, "8-K/A", D(2024, 1, 9), "2.02"),        # amendment: not a new earnings date
        (1, "8-K", D(2024, 1, 10), "5.02,9.01"),    # not earnings
        (1, "8-K", D(2024, 1, 13), "2.02"),         # Saturday -> Monday 2024-01-15, idx 10
        (1, "8-K", D(2024, 1, 15), "2.02,7.01"),    # same day as the previous one: one row
        (1, "8-K", D(2024, 1, 16), "12.02"),        # not item 2.02
        (2, "8-K", D(2024, 1, 3), None),
    ], EV)
    got = sorted((r.issuer_cik, r.e_d0) for r in ge.earnings_days(ev, day0_table(spark)).collect())
    assert got == [(1, 1), (1, 10)]


def calendar_rows(spark, events, max_gap=None):
    ed = spark.createDataFrame(events, "issuer_cik long, e_d0 int")
    old = ge.MAX_GAP
    if max_gap is not None:
        ge.MAX_GAP = max_gap
    try:
        return {(r.issuer_cik, r.d0): (r.since_last, r.to_next) for r in ge.earnings_calendar(ed).collect()}
    finally:
        ge.MAX_GAP = old


def test_earnings_calendar_since_last_and_to_next(spark):
    cal = calendar_rows(spark, [(1, 100), (1, 163), (1, 226)])
    assert cal[(1, 100)] == (0, 63)          # earnings day
    assert cal[(1, 162)] == (62, 1)          # the day before the next one
    assert cal[(1, 163)] == (0, 63)          # the next earnings day starts the next cycle
    assert (1, 99) not in cal                # before the first earnings 8-K: no calendar
    assert (1, 226) not in cal               # after the last one: no calendar
    assert len(cal) == 126


def test_earnings_calendar_skips_long_gaps(spark):
    cal = calendar_rows(spark, [(1, 0), (1, 63), (1, 300), (1, 363)], max_gap=126)
    assert (1, 62) in cal and (1, 100) not in cal and (1, 300) in cal
    assert {d for _, d in cal} == set(range(0, 63)) | set(range(300, 363))


def windows(spark, rows):
    df = spark.createDataFrame(rows, "k string, since_last int, to_next int")
    return {r.k: (r.win, r.win40, r.rel) for r in ge.add_windows(df).collect()}


def test_windows_blackout_proxy_and_sensitivity(spark):
    w = windows(spark, [("day0", 0, 63), ("pre1", 62, 1), ("pre20", 43, 20), ("pre21", 42, 21), ("pre40", 23, 40),
                        ("pre41", 22, 41), ("post1", 1, 62), ("post20", 20, 43), ("mid", 30, 33),
                        ("nocal", None, None), ("short_cycle", 5, 10), ("far", 70, 70)])
    assert w["day0"] == ("day 0", "day 0", 0)
    assert w["pre1"] == ("pre 1-20", "pre 1-40", -1)
    assert w["pre20"] == ("pre 1-20", "pre 1-40", -20)
    assert w["pre21"][:2] == ("mid", "pre 1-40")
    assert w["pre40"][:2] == ("mid", "pre 1-40")
    assert w["pre41"][:2] == ("mid", "mid")
    assert w["post1"] == ("post 1-20", "post 1-20", 1)
    assert w["post20"] == ("post 1-20", "post 1-20", 20)
    assert w["mid"] == ("mid", "pre 1-40", 30)   # rel: closer to the last earnings 8-K than to the next
    assert w["nocal"] == ("no calendar", "no calendar", None)
    assert w["short_cycle"][:2] == ("pre 1-20", "pre 1-40")   # pre wins over post when both apply
    assert w["far"][2] is None                                   # beyond +-63


def test_shares_real_vs_placebo():
    real = pd.DataFrame({"seed": -1, "plan": "plan", "win": ["pre 1-20", "mid", "no calendar"], "n": [10, 90, 50]})
    plac = pd.DataFrame({"seed": [0, 0, 1, 1], "plan": "plan", "win": ["pre 1-20", "mid"] * 2, "n": [30, 70, 20, 80]})
    s = ge.shares(real, plac, {"plan": "plan"}, "win", ["pre 1-20", "mid"])
    assert s["n_with_calendar"] == 100 and s["no_calendar_share"] == pytest.approx(50 / 150)
    assert s["pre 1-20"]["real"] == pytest.approx(0.10)
    assert s["pre 1-20"]["placebo_mean"] == pytest.approx(0.25)
    assert s["pre 1-20"]["ratio"] == pytest.approx(0.4)
    assert s["pre 1-20"]["z"] < 0


def bucket_rows(spark, rows):
    df = spark.createDataFrame(rows, "k string, plan_text boolean, plan_adopt_date date, trans_date date")
    return {r.k: (r.group, r.bucket) for r in gp.plan_bucket(df).collect()}


def test_plan_bucket_periods_and_adoption_split(spark):
    b = bucket_rows(spark, [
        ("np_before", False, None, D(2023, 3, 31)), ("np_after", None, None, D(2023, 4, 1)),
        ("p_before", True, D(2022, 1, 1), D(2023, 3, 31)),
        ("p_new", True, D(2023, 2, 27), D(2023, 6, 1)), ("p_old", True, D(2023, 2, 24), D(2023, 6, 1)),
        ("p_undated", True, None, D(2024, 1, 1))])
    assert b["np_before"] == ("non-plan · before", "non-plan · before")
    assert b["np_after"] == ("non-plan · after", "non-plan · after")      # null plan_text = non-plan
    assert b["p_before"] == ("plan · before", "plan · before")
    assert b["p_new"] == ("plan · after", "plan · after · new-rule")       # adopted on the rule's start date
    assert b["p_old"] == ("plan · after", "plan · after · grandfathered")
    assert b["p_undated"] == ("plan · after", "plan · after · undated")


def test_winsor_clips_and_keeps_nulls(spark):
    df = spark.createDataFrame([(0.5,), (-0.5,), (0.01,), (None,)], "ar double")
    got = [r.w for r in df.select(gp.winsor("ar", -0.2, 0.3).alias("w")).collect()]
    assert got == [0.3, -0.2, 0.01, None]          # a missing return must not become the lower bound


def test_with_groups_counts_sub_rows_in_both_cells():
    df = pd.DataFrame({"bucket": ["plan · after · new-rule", "plan · after · undated", "plan · before"], "n": [1, 2, 4]})
    g = gp.with_groups(df).groupby("cell").n.sum().to_dict()
    assert g == {"plan · after": 3, "plan · after · new-rule": 1, "plan · after · undated": 2, "plan · before": 4}


def test_joint_boot_estimate_is_pooled_ratio():
    names, est, boot = gp.joint_boot(np.array([1, 1, 2]), ["a", "a", "b"], np.array([1.0, 3.0, 5.0]),
                                     np.array([1.0, 1.0, 2.0]), np.random.default_rng(0), b=20)
    assert names == ["a", "b"]
    assert est == pytest.approx([2.0, 2.5])
    assert boot.shape == (20, 2)


def test_joint_boot_ignores_units_with_no_values():
    # insider 2 has no non-missing return in cell a: Spark gives sum null, count 0
    names, est, boot = gp.joint_boot(np.array([1, 2, 2]), ["a", "a", "b"], np.array([1.0, np.nan, 4.0]),
                                     np.array([2.0, 0.0, 1.0]), np.random.default_rng(0), b=20)
    assert est == pytest.approx([0.5, 4.0])
    # draws without insider 2 leave cell b empty (nan, skipped by nanpercentile); no draw is contaminated
    b = boot[:, 1]
    assert np.isfinite(b).any() and (b[np.isfinite(b)] == 4.0).all()
    assert (boot[np.isfinite(boot[:, 0]), 0] == 0.5).all()


def test_joint_boot_resamples_units_jointly():
    # every insider's cell-b mean is its cell-a mean + 0.05: a joint draw keeps the difference exactly 0.05,
    # independent draws would not.
    rng = np.random.default_rng(1)
    a = rng.normal(0, 0.1, 200)
    units = np.r_[np.arange(200), np.arange(200)]
    cells = ["a"] * 200 + ["b"] * 200
    names, est, boot = gp.joint_boot(units, cells, np.r_[a, a + 0.05], np.ones(400), rng, b=200)
    c = gp.contrasts(names, est, boot, {"b - a": (["b"], ["a"])})["b - a"]
    assert c["est"] == pytest.approx(0.05)
    assert c["ci"] == pytest.approx([0.05, 0.05])
    lo, hi = np.percentile(boot[:, 0], [2.5, 97.5])
    assert lo < a.mean() < hi and hi - lo > 0.01


def test_contrasts_diff_in_diff_and_missing_cells():
    names = ["plan · before", "non-plan · before", "plan · after", "non-plan · after"]
    est = np.array([0.10, 0.04, 0.03, 0.05])
    boot = np.tile(est, (10, 1))
    c = gp.contrasts(names, est, boot)
    assert c["plan - non-plan, before"]["est"] == pytest.approx(0.06)
    assert c["plan - non-plan, after"]["est"] == pytest.approx(-0.02)
    assert c["diff-in-diff"]["est"] == pytest.approx(-0.08)
    assert "new-rule plan - non-plan, after" not in c            # cell absent: contrast skipped


def test_issuer_did_paired_edges():
    ri = pd.DataFrame({"seed": -1, "cell": ["x", "x", "y"], "issuer_cik": [1, 2, 1], "hits": [10, 4, 5], "dm": [6, 4, 1]})
    pi = pd.DataFrame({"seed": [0, 1, 0, 0], "cell": ["x", "x", "x", "y"], "issuer_cik": [1, 1, 2, 1],
                       "hits": [10, 10, 4, 5], "dm": [4, 6, 2, 1]})
    r = gp.issuer_did(ri, pi, np.random.default_rng(0), b=50)
    # x: issuer 1 0.6 - 0.5, issuer 2 1.0 - 0.5 -> mean 0.3; y: issuer 1 0.2 - 0.2 = 0
    assert r["cells"]["x"]["est"] == pytest.approx(0.3)
    assert r["cells"]["y"]["est"] == pytest.approx(0.0)
