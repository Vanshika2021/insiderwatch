"""jobs/analysis/summary_counts.py and flag_returns.py: flag definitions, event-type dimension, counts."""
import datetime as dt

import pytest

pytest.importorskip("pyspark")
from pyspark.sql import functions as F  # noqa: E402

import flag_returns as fr  # noqa: E402
import summary_counts as sc  # noqa: E402

D = dt.date
COLS = ("k string, issuer_cik long, owner_cik long, accession_number string, trans_code string, trans_date date, value double, "
        "owner_role string, label string, strong_alert boolean, event_material boolean, direction_match boolean, "
        "days_to_event int, event_items string, ticker string, issuer_name string")
ROWS = [
    # k   owner acc  code date             value  role        label            strong mat   dm    days items
    ("a", 10, 1, "f1", "S", D(2021, 3, 1), 1e6, "officer", "opportunistic", True, True, True, 3, "2.02,9.01", "AAA", "ALPHA"),
    ("b", 10, 1, "f1", "S", D(2021, 3, 1), 2e6, "officer", "opportunistic", True, True, True, 3, "2.02,9.01", "AAA", "ALPHA"),
    ("c", 10, 2, "f2", "P", D(2022, 5, 2), 5e4, "director", "routine", False, True, True, 10, "5.02", "AAA", "ALPHA"),
    ("d", 20, 3, "f3", "S", D(2022, 6, 1), 1e5, "director", "opportunistic", None, True, False, 1, "1.01", "BBB", "BETA"),
    ("e", 30, 3, "f4", "P", D(2022, 6, 9), 1e5, "10% owner", "opportunistic", False, None, False, None, None, None, "GAMMA"),
]


@pytest.fixture(scope="module")
def df(spark):
    return sc.company_names(sc.flag_columns(spark.createDataFrame(ROWS, COLS)))


def test_flag_definitions(df):
    got = {r.k: (r.strong, r.proposal_flag) for r in df.collect()}
    assert got["a"] == (True, True)
    assert got["c"] == (False, False)      # material, right side, but routine insider
    assert got["d"] == (False, False)      # null strong_alert -> False; wrong side
    assert got["e"] == (False, False)      # no linked 8-K (nulls) -> not flagged


def test_event_type_dimension(df):
    got = {r.k: r.e for r in df.select("k", sc.dims()["event_type"].alias("e")).collect()}
    assert got == {"a": "2.02 earnings", "b": "2.02 earnings", "c": "5.02 exec change", "d": "1.01 agreement",
                   "e": "no 8-K within 30 days"}


def test_counts_trades_filings_and_flags(df):
    rows = {r.key: r for r in sc.counts(df, "company", sc.dims()["company"]).collect()}
    a = rows["AAA · ALPHA · 10"]
    assert (a.n_trades, a.n_filings, a.n_strong, a.n_strong_filings, a.n_proposal_flag) == (3, 2, 2, 1, 2)
    assert a.value_usd == pytest.approx(3.05e6)
    assert a.strong_per_1k == pytest.approx(666.667)
    assert "? · GAMMA · 30" in rows                        # missing ticker kept, not dropped
    tot = sc.counts(df, "total", sc.dims()["total"]).first()
    assert (tot.n_trades, tot.n_filings) == (5, 4)


def test_signed_return_flips_sales(spark):
    d = spark.createDataFrame([("P", 0.1), ("S", 0.1), ("S", None)], "trans_code string, ar double")
    assert [r.s for r in d.select(fr.signed("ar").alias("s")).collect()] == [0.1, -0.1, None]


def test_company_label_uses_latest_name(spark):
    d = spark.createDataFrame([(1, "OLD", "Old Name Inc", D(2019, 1, 1)), (1, "NEW", "New Name Inc", D(2023, 1, 1))],
                              "issuer_cik long, ticker string, issuer_name string, trans_date date")
    keys = {r.k for r in sc.company_names(d).select(sc.dims()["company"].alias("k")).collect()}
    assert keys == {"NEW · New Name Inc · 1"}          # one company, not two
