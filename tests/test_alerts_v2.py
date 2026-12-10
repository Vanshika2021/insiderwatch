"""jobs/alerts_v2.py: plan / young_plan flags, materiality fallback, v2 rule_score and strong_alert."""
import pytest

pytest.importorskip("pyspark")

import alerts_v2  # noqa: E402

A_COLS = ("accession_number string, trans_sk long, aff_10b5_1 boolean, days_to_event int, event_material boolean, "
          "rs_event double, rs_proximity double, rs_size double, rs_role double, rs_history double, rs_10b5_1 double, "
          "rule_score double, ml_score double, strong_alert boolean")

# v1 parts: event, proximity, size, role, history, 10b5_1 ; v1 rule_score = clamp(sum)
ROWS = [
    # id    checkbox  days  material  event prox  size  role  hist  10b5   v1    ml
    ("a1", 1, True, 2, True, 40.0, 14.5, 0.0, 15.0, 0.0, -15.0, 54.5, 99.0),   # checkbox, young plan
    ("a2", 1, True, 2, True, 40.0, 14.5, 0.0, 15.0, 0.0, -15.0, 54.5, 99.0),   # checkbox, old plan
    ("a3", 1, None, 5, True, 40.0, 13.0, 0.0, 15.0, 0.0, 0.0, 68.0, 96.0),     # footnote plan only, young
    ("a4", 1, None, 5, True, 40.0, 13.0, 0.0, 15.0, 0.0, 0.0, 68.0, 96.0),     # footnote plan only, old
    ("a5", 1, True, None, None, 0.0, 0.0, 0.0, 15.0, 0.0, -15.0, 0.0, 50.0),   # checkbox, plan without a date
    ("a6", 1, False, 10, None, 0.0, 10.5, 0.0, 10.0, 0.0, 0.0, 20.5, None),    # linked 8-K, materiality unknown
    ("a7", 1, False, None, None, 0.0, 0.0, 0.0, 10.0, 0.0, 0.0, 10.0, 80.0),   # no linked 8-K
    ("a8", 1, False, 3, False, 0.0, 14.0, 0.0, 15.0, 0.0, 0.0, 29.0, 90.0),    # linked, known not material
    ("a9", 1, False, 1, True, 10.0, 15.0, 0.0, 15.0, 0.0, 0.0, 40.0, 90.0),    # linked, material opposite
]
FLAGS = [("a1", 1, True), ("a2", 1, True), ("a3", 1, True), ("a4", 1, True), ("a5", 1, True)]
AGE = [("a1", 1, 30), ("a2", 1, 200), ("a3", 1, 89), ("a4", 1, 90)]


@pytest.fixture(scope="module")
def v2(spark):
    a = spark.createDataFrame([r[:12] + (r[12], (r[11] >= 70 and (r[12] or 0) >= 95)) for r in ROWS], A_COLS)
    flags = spark.createDataFrame(FLAGS, "accession_number string, trans_sk long, plan_text boolean")
    age = spark.createDataFrame(AGE, "accession_number string, trans_sk long, plan_age_days int")
    df = alerts_v2.add_plan_columns(a, flags, age).cache()
    w_unknown = alerts_v2.unknown_event_weight(df)
    out = alerts_v2.rescore_v2(df, 5.0, w_unknown)
    return w_unknown, {r.accession_number: r for r in out.collect()}


def test_plan_and_young_plan(v2):
    _, r = v2
    assert [r[k].plan for k in ("a1", "a2", "a3", "a4", "a5", "a6")] == [True] * 5 + [False]
    assert r["a1"].young_plan and r["a3"].young_plan
    assert not r["a2"].young_plan
    assert not r["a4"].young_plan           # 90 days is not < 90
    assert not r["a5"].young_plan           # no adoption date -> not young
    assert r["a6"].plan_text is False       # missing plan_flags row filled with False


def test_materiality_unknown_only_for_linked_events_without_materiality(v2):
    _, r = v2
    assert r["a6"].materiality_unknown
    assert not r["a7"].materiality_unknown   # nothing linked
    assert not r["a8"].materiality_unknown


def test_unknown_event_weight_is_mean_over_linked_known(v2):
    w, r = v2
    # linked with known materiality: a1, a2, a3, a4 (40 each), a8 (0), a9 (10)
    assert w == round((40 * 4 + 0 + 10) / 6, 2)
    assert r["a6"].rs_event == pytest.approx(w) and r["a6"].rs_event_v1 == 0.0
    assert r["a7"].rs_event == 0.0
    assert r["a6"].unknown_event_weight == pytest.approx(w)


def test_discount_and_young_plan_points(v2):
    _, r = v2
    assert (r["a1"].rs_10b5_1, r["a1"].rs_young_plan) == (0, 5.0)    # young checkbox plan: no discount, +5
    assert (r["a2"].rs_10b5_1, r["a2"].rs_young_plan) == (-15, 0.0)  # old checkbox plan keeps the v1 discount
    assert (r["a3"].rs_10b5_1, r["a3"].rs_young_plan) == (0, 5.0)    # young footnote plan: +5
    assert (r["a4"].rs_10b5_1, r["a4"].rs_young_plan) == (0, 0.0)    # old footnote plan: no new discount
    assert r["a5"].rs_10b5_1 == -15
    assert r["a1"].rs_10b5_1_v1 == -15.0


def test_rule_score_and_strong_alert(v2):
    _, r = v2
    assert r["a1"].rule_score == pytest.approx(40 + 14.5 + 15 + 5)       # 74.5, was 54.5
    assert r["a1"].rule_score_v1 == 54.5
    assert r["a1"].strong_alert and not r["a1"].strong_alert_v1
    assert r["a2"].rule_score == 54.5 and not r["a2"].strong_alert
    assert r["a3"].rule_score == 73.0 and r["a3"].strong_alert          # 68 + 5, ml 96
    assert r["a4"].rule_score == 68.0 and not r["a4"].strong_alert
    assert r["a5"].rule_score == 0.0                                     # 15 - 15
    assert r["a6"].strong_alert is False                                 # ml_score null -> not strong
    assert r["a6"].young_plan_weight == 5.0
