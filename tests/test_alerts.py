"""jobs/alerts.py: rule_score parts, clamping, ML features and winsorizing."""
import pytest

pytest.importorskip("pyspark")
pytest.importorskip("sklearn")

import alerts  # noqa: E402

COLS = ("id int, event_material boolean, direction_match boolean, days_to_event int, value_vs_median double, "
        "owner_role string, label string, aff_10b5_1 boolean")


def score(spark, rows):
    df = alerts.add_rule_score(spark.createDataFrame(rows, COLS))
    return {r.id: r for r in df.collect()}


@pytest.fixture(scope="module")
def scored(spark):
    return score(spark, [
        # id, material, match, days, value/median, role, label, 10b5-1
        (1, True, True, 1, 16.0, "officer", "opportunistic", False),      # every positive part at max
        (2, True, False, 30, 4.0, "director", "routine", True),           # opposite direction, far, plan
        (3, None, False, None, None, "other", "insufficient_history", None),  # no link, no history
        (4, None, False, None, 0.5, "other", "routine", True),            # negative total -> clamped to 0
        (5, None, False, 10, 1000.0, "10% owner", "insufficient_history", False),  # linked, materiality unknown
        (6, False, True, 16, 2.0, "officer", "opportunistic", None),     # linked, not material
        (7, True, True, 31, 1.0, None, "insufficient_history", False),   # role missing
    ])


def test_event_part(scored):
    assert scored[1].rs_event == 40          # material and direction match
    assert scored[2].rs_event == 10          # material, opposite direction
    assert scored[3].rs_event == 0           # no linked 8-K
    assert scored[5].rs_event == 0           # materiality unknown (no prices) counts as not material in v1
    assert scored[6].rs_event == 0           # direction match alone is not enough


def test_proximity_part(scored):
    assert scored[1].rs_proximity == pytest.approx(15.0)          # day 1
    assert scored[2].rs_proximity == pytest.approx(0.5)           # day 30
    assert scored[5].rs_proximity == pytest.approx(15 * 21 / 30)  # day 10
    assert scored[6].rs_proximity == pytest.approx(7.5)           # day 16
    assert scored[3].rs_proximity == 0.0                          # no link


def test_size_part(scored):
    assert scored[1].rs_size == pytest.approx(15.0)       # 16x median: full points
    assert scored[2].rs_size == pytest.approx(7.5)        # 4x: log2 = 2 of 4
    assert scored[6].rs_size == pytest.approx(3.75)       # 2x
    assert scored[7].rs_size == pytest.approx(0.0)        # at the median
    assert scored[4].rs_size == pytest.approx(0.0)        # below the median: clipped at 0, never negative
    assert scored[5].rs_size == pytest.approx(15.0)       # capped at 15
    assert scored[3].rs_size == 0.0                       # no prior history: neutral


def test_role_history_and_plan_parts(scored):
    assert [scored[i].rs_role for i in (1, 2, 5, 3, 7)] == [15, 10, 5, 0, 0]
    assert scored[1].rs_history == 15 and scored[2].rs_history == -10 and scored[3].rs_history == 0
    assert scored[2].rs_10b5_1 == -15
    assert scored[1].rs_10b5_1 == 0 and scored[3].rs_10b5_1 == 0   # false and null (pre-2023) -> 0


def test_total_is_sum_of_parts_clamped(scored):
    assert scored[1].rule_score == 100.0
    assert scored[2].rule_score == pytest.approx(10 + 0.5 + 7.5 + 10 - 10 - 15)
    assert scored[3].rule_score == 0.0
    assert scored[4].rule_score == 0.0                 # -25 clamped up to 0
    assert scored[5].rule_score == pytest.approx(10.5 + 15 + 5)
    assert scored[6].rule_score == pytest.approx(7.5 + 3.75 + 15 + 15)


def test_positive_weights_sum_to_100():
    assert (alerts.W_MATERIAL_MATCH + alerts.W_PROXIMITY + alerts.W_SIZE + max(alerts.W_ROLE.values())
            + max(alerts.W_HISTORY.values())) == 100


def test_ml_features(spark):
    rows = [(1, 999.0, 0.5, None, None, None, False, "director", "S", "routine", None),
            (2, 9.0, 8.0, 3, -0.2, True, True, "10% owner", "P", "opportunistic", True)]
    df = spark.createDataFrame(rows, "id int, value double, value_vs_median double, days_to_event int, event_ar_5 double, "
                                     "event_material boolean, direction_match boolean, owner_role string, trans_code string, "
                                     "label string, aff_10b5_1 boolean")
    f = {r.id: r for r in alerts.add_features(df).collect()}
    a, b = f[1], f[2]
    assert a.log_value == pytest.approx(3.0) and b.log_value == pytest.approx(1.0)
    assert a.log_value_vs_median == 0.0                      # one-sided: below median -> 0
    assert b.log_value_vs_median == pytest.approx(3.0)
    assert a.days_to_event_f == 31.0 and b.days_to_event_f == 3.0
    assert a.event_abs_ar_5 == 0.0 and b.event_abs_ar_5 == pytest.approx(0.2)
    assert (a.material_f, a.direction_match_f, a.aff_10b5_1_f) == (0.0, 0.0, 0.0)
    assert (b.material_f, b.direction_match_f, b.aff_10b5_1_f) == (1.0, 1.0, 1.0)
    assert (a.is_officer_f, a.is_director_f, a.is_ten_pct_f) == (0.0, 1.0, 0.0)
    assert (b.is_officer_f, b.is_director_f, b.is_ten_pct_f) == (0.0, 0.0, 1.0)
    assert (a.is_purchase, b.is_purchase) == (0.0, 1.0)
    assert (a.is_routine, a.is_opportunistic, b.is_routine, b.is_opportunistic) == (1.0, 0.0, 0.0, 1.0)
    assert all(getattr(a, c) is not None for c in alerts.FEATURES)


def test_winsorize_clips_and_keeps_nulls(spark):
    df = spark.createDataFrame([(float(i),) for i in range(1, 101)] + [(None,)], "x double")
    out, qs = alerts.winsorize(df, ["x"])
    lo, hi = qs["x"]
    vals = [r.x for r in out.collect()]
    assert None in vals
    vals = [v for v in vals if v is not None]
    assert min(vals) == lo and max(vals) == hi
    assert lo <= 2.0 and hi >= 99.0
    assert sorted(vals)[1:-1] == [float(i) for i in range(2, 100)]
