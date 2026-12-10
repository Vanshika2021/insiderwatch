"""jobs/analysis/phase6_model.py: label rule and the leakage-sensitive features."""
import pytest

pytest.importorskip("pyspark")
pytest.importorskip("pyspark.ml")

import phase6_model as p6  # noqa: E402

TR = "accession_number string, trans_sk long, issuer_cik long, trans_code string, t_d0 int"
EV = "issuer_cik long, e_d0 int, event_accession string, ar_5 double, is_202 boolean"
CUT = 0.2


def labels(spark, trades, events):
    tr = spark.createDataFrame(trades, TR)
    ev = spark.createDataFrame(events, EV)
    return {r.accession_number: r for r in p6.label_trades(tr, ev, CUT).collect()}


def test_label_uses_nearest_material_event_and_direction(spark):
    events = [(1, 12, "e12", 0.05, False),    # not material
              (1, 15, "e15", -0.30, False),   # nearest material: down
              (1, 20, "e20", 0.40, False)]    # later material: up
    r = labels(spark, [("S", 1, 1, "S", 10), ("P", 1, 1, "P", 10)], events)
    assert (r["S"].label, r["S"].label_any) == (1, 1)
    assert (r["P"].label, r["P"].label_any) == (0, 1)   # nearest material goes the wrong way; a later one is right


def test_label_window_is_1_to_30_trading_days(spark):
    events = [(1, 10, "same_day", -0.5, False), (1, 41, "day31", -0.5, False), (2, 40, "day30", -0.5, False)]
    r = labels(spark, [("a", 1, 1, "S", 10), ("b", 1, 2, "S", 10)], events)
    assert "a" not in r                       # no 8-K in 1..30 -> no row (filled with 0 by the job)
    assert r["b"].label == 1


def test_label_unknown_when_only_unpriced_events(spark):
    r = labels(spark, [("u", 1, 1, "S", 10), ("k", 1, 2, "S", 10)],
               [(1, 12, "x", None, False), (2, 12, "y", None, False), (2, 13, "z", 0.01, False)])
    assert r["u"].label == 0 and r["u"].label_unknown == 1
    assert r["k"].label_unknown == 1          # one unknown, none material -> still uncertain


def test_issuer_event_history_is_known_before_the_trade(spark):
    ev = spark.createDataFrame([(1, 5, "a", 0.30, True),    # earnings 8-K, material, known from day 11
                                (1, 9, "b", None, False),    # unpriced
                                (1, 20, "c", 0.01, False)], EV)  # same day as the second query: excluded
    q = spark.createDataFrame([(1, 5), (1, 8), (1, 12), (1, 20)], "issuer_cik long, t_d0 int")
    r = {x.t_d0: x for x in p6.issuer_event_features(q, ev, CUT).collect()}
    assert r[5].n_8k_252 is None and r[5].last202 is None      # an 8-K on the trade day is not counted
    assert r[8].n_8k_252 == 1 and r[8].last202 == 5
    assert r[8].n_priced_504 is None or r[8].n_priced_504 == 0  # ar_5 window of the day-5 8-K not closed yet
    assert (r[12].n_mat_504, r[12].n_priced_504) == (1, 1)
    assert r[20].n_8k_252 == 2                                  # day-20 8-K excluded


def test_price_features_stop_at_day_minus_one(spark):
    g = 1.01
    px = spark.createDataFrame([("X", i, 100 * g ** i) for i in range(200)],
                               "ticker string, idx int, close double")
    q = spark.createDataFrame([("X", 150), ("X", 3)], "ticker string, t_d0 int")
    r = {x.t_d0: x for x in p6.price_features(q, px).collect()}
    assert r[150].ret_pre_5 == pytest.approx(g ** 5 - 1)
    assert r[150].ret_pre_60 == pytest.approx(g ** 60 - 1)
    assert r[150].vol_60 == pytest.approx(0.0, abs=1e-9)
    assert r[3].ret_pre_5 is None and r[3].vol_60 is None      # not enough history


def test_every_feature_has_a_reason():
    assert all(len(v) > 10 for v in p6.FEATURES.values())
    banned = {"days_to_event", "event_ar_5", "event_material", "direction_match", "rs_event", "rs_proximity",
              "ar_5", "ar_20", "ar_60", "ml_score", "rule_score"}
    assert not banned & set(p6.FEATURES)
