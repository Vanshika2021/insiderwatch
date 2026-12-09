"""jobs/returns.py: trading calendar, day 0, abnormal returns vs SPY / EW index, market model.

A tiny silver_prices is written to a temp dir and config.HDFS_SILVER is pointed at it, so the real
calendar() code runs. Prices grow geometrically, so every expected return is known in closed form.
"""
import datetime as dt
import math

import numpy as np
import pytest

pytest.importorskip("pyspark")
from pyspark.sql import functions as F  # noqa: E402

import config  # noqa: E402
import returns  # noqa: E402

START = dt.date(2024, 1, 1)      # a Monday
N_DAYS = 40                      # trading days (weekdays only)
G_STOCK, G_SPY = 1.01, 1.002     # daily growth factors


def weekdays(n, start=START):
    out, d = [], start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d += dt.timedelta(days=1)
    return out


DAYS = weekdays(N_DAYS)


@pytest.fixture(scope="module")
def prices(spark, tmp_path_factory):
    rows = []
    for i, d in enumerate(DAYS):
        rows.append(("SPY", d, 400 * G_SPY ** i, 1.0e6, d.year))
        rows.append(("AAA", d, 10 * G_STOCK ** i, 1.0e3, d.year))
        if i != 7:                                    # BBB has no close on trading day 7
            rows.append(("BBB", d, 50.0, 1.0e3, d.year))
    path = tmp_path_factory.mktemp("silver")
    (spark.createDataFrame(rows, "ticker string, date date, close double, volume double, year int")
     .write.partitionBy("year").parquet(str(path / "silver_prices")))
    return str(path)


@pytest.fixture(scope="module")
def cal_parts(spark, prices):
    old = config.HDFS_SILVER
    config.HDFS_SILVER = prices
    try:
        cal, day0, spy_px, px = returns.calendar(spark)
        yield cal.cache(), day0.cache(), spy_px.cache(), px.cache()
    finally:
        config.HDFS_SILVER = old


def ar_rows(spark, cal_parts, pairs, base, horizons, benches=None):
    cal, day0, spy_px, px = cal_parts
    p = spark.createDataFrame(pairs, "ticker string, event_date date")
    out = returns.abnormal_returns(p, base, horizons, day0, px, cal, benches or {"spy": spy_px})
    return {(r.ticker, r.event_date): r for r in out.collect()}


def test_calendar_indexes_spy_trading_days(cal_parts):
    cal, day0, _, _ = cal_parts
    got = {r.date: r.idx for r in cal.collect()}
    assert got == {d: i for i, d in enumerate(DAYS)}


def test_day0_is_next_trading_day_for_weekends(cal_parts):
    _, day0, _, _ = cal_parts
    d0 = {r.event_date: r.d0 for r in day0.collect()}
    assert d0[dt.date(2024, 1, 5)] == 4          # Friday is a trading day
    assert d0[dt.date(2024, 1, 6)] == 5          # Saturday -> Monday
    assert d0[dt.date(2024, 1, 7)] == 5          # Sunday -> Monday
    assert d0[dt.date(2024, 1, 8)] == 5


def test_trade_returns_base_day0_and_market_adjusted(spark, cal_parts):
    r = ar_rows(spark, cal_parts, [("AAA", DAYS[3])], base=0, horizons=[5, 20])[("AAA", DAYS[3])]
    assert r.d0 == 3 and r.day0_date == DAYS[3]
    for k in (5, 20):
        ret, spy = G_STOCK ** k - 1, G_SPY ** k - 1
        assert getattr(r, f"ret_{k}") == pytest.approx(ret)
        assert getattr(r, f"spy_ret_{k}") == pytest.approx(spy)
        assert getattr(r, f"ar_{k}") == pytest.approx(ret - spy)


def test_event_returns_base_is_day_minus_one(spark, cal_parts):
    # [0, +1] window: close[d0 + 1] / close[d0 - 1] - 1 = g^2 - 1, so the filing-day move is included.
    r = ar_rows(spark, cal_parts, [("AAA", DAYS[10])], base=-1, horizons=[1, 5])[("AAA", DAYS[10])]
    assert r.ret_1 == pytest.approx(G_STOCK ** 2 - 1)
    assert r.ret_5 == pytest.approx(G_STOCK ** 6 - 1)
    assert r.ar_5 == pytest.approx((G_STOCK ** 6 - 1) - (G_SPY ** 6 - 1))


def test_weekend_event_uses_next_trading_day(spark, cal_parts):
    sat = dt.date(2024, 1, 6)
    r = ar_rows(spark, cal_parts, [("AAA", sat)], base=0, horizons=[5])[("AAA", sat)]
    assert r.day0_date == dt.date(2024, 1, 8)
    assert r.ret_5 == pytest.approx(G_STOCK ** 5 - 1)


def test_missing_close_gives_null_not_carry_forward(spark, cal_parts):
    # BBB has no close on day 7: a window ending on day 7 is null, one ending on day 8 is not.
    got = ar_rows(spark, cal_parts, [("BBB", DAYS[2]), ("BBB", DAYS[3])], base=0, horizons=[5])
    assert got[("BBB", DAYS[2])].ret_5 is None and got[("BBB", DAYS[2])].ar_5 is None
    assert got[("BBB", DAYS[3])].ret_5 == pytest.approx(0.0)
    assert got[("BBB", DAYS[3])].ar_5 == pytest.approx(-(G_SPY ** 5 - 1))


def test_window_past_end_of_data_is_null(spark, cal_parts):
    r = ar_rows(spark, cal_parts, [("AAA", DAYS[30])], base=0, horizons=[5, 20])[("AAA", DAYS[30])]
    assert r.ret_5 == pytest.approx(G_STOCK ** 5 - 1)
    assert r.ret_20 is None and r.ar_20 is None


def test_unknown_ticker_has_null_returns(spark, cal_parts):
    r = ar_rows(spark, cal_parts, [("ZZZ", DAYS[3])], base=0, horizons=[5])[("ZZZ", DAYS[3])]
    assert r.ret_5 is None and r.ar_5 is None


def test_extra_benchmark_only_on_bench_horizons(spark, cal_parts):
    _, _, spy_px, _ = cal_parts
    ew = spark.createDataFrame([(i, 1.0 * 1.003 ** i) for i in range(N_DAYS)], "idx int, ew double")
    r = ar_rows(spark, cal_parts, [("AAA", DAYS[3])], base=0, horizons=[5, 20], benches={"spy": spy_px, "ew": ew})
    r = r[("AAA", DAYS[3])].asDict()
    assert "ar_ew_5" not in r                                   # 5 is not in BENCH_HORIZONS
    assert r["ew_ret_20"] == pytest.approx(1.003 ** 20 - 1)
    assert r["ar_ew_20"] == pytest.approx((G_STOCK ** 20 - 1) - (1.003 ** 20 - 1))
    assert r["ar_20"] == pytest.approx((G_STOCK ** 20 - 1) - (G_SPY ** 20 - 1))


def test_daily_returns_skip_gaps(spark, cal_parts):
    _, _, _, px = cal_parts
    dr = {(r.ticker, r.idx): r.r for r in returns.daily_returns(px).collect()}
    assert dr[("AAA", 1)] == pytest.approx(G_STOCK - 1)
    assert ("AAA", 0) not in dr                     # no previous day
    assert ("BBB", 8) not in dr                     # previous day 7 missing: no return across the gap
    assert dr[("BBB", 9)] == pytest.approx(0.0)


def test_ew_index_filters_and_chains(spark):
    # Day 1: A +10%, B +30% -> mean 20%. C (prev close < $1) and D (|r| > 50%) are excluded.
    dr = spark.createDataFrame([("A", 1, 10.0, 0.10), ("B", 1, 10.0, 0.30), ("C", 1, 0.5, 0.90),
                                ("D", 1, 10.0, 0.80), ("A", 2, 11.0, -0.10)],
                               "ticker string, idx int, prev_close double, r double")
    cal = spark.createDataFrame([(i,) for i in range(4)], "idx int")
    lv = {r.idx: r.ew for r in returns.ew_index(spark, dr, cal).collect()}
    assert lv[0] == pytest.approx(1.0)
    assert lv[1] == pytest.approx(1.2)
    assert lv[2] == pytest.approx(1.2 * 0.9)
    assert lv[3] == pytest.approx(1.2 * 0.9)        # no returns on day 3: flat


def test_market_model_recovers_alpha_and_beta(spark):
    rng = np.random.default_rng(0)
    n, alpha, beta = 300, 0.0004, 1.5
    x = rng.normal(0, 0.01, n)
    spy = np.cumprod(np.r_[100.0, 1 + x[1:]])
    stock = np.cumprod(np.r_[20.0, 1 + alpha + beta * x[1:]])
    spy_px = spark.createDataFrame([(i, float(v)) for i, v in enumerate(spy)], "idx int, spy double")
    px = spark.createDataFrame([("S", i, float(v)) for i, v in enumerate(stock)], "ticker string, idx int, close double")
    mm = {r.d0: r for r in returns.market_model(returns.daily_returns(px), spy_px).collect()}
    r = mm[299]                                      # window idx 49..269
    assert r.mm_n == 221
    assert r.beta == pytest.approx(beta, rel=1e-6)
    assert r.alpha == pytest.approx(alpha, abs=1e-9)
    # Fewer than MM_MIN_DAYS (120) daily returns in the window -> no row.
    # The first d0 with 120 returns (idx 1..d0-30) is 150.
    assert min(mm) == 150 and math.isfinite(mm[150].beta)
