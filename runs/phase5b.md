# Phase 5b: upgraded replication (benchmarks, separate labels, calendar-time portfolios)

Run on 2026-12-06/07 on YARN with `scripts/run_phase5b.sh` (`IW_RUN=full`, all outputs under `shared/full/`). Phase 5a found no routine vs opportunistic difference using trade-level returns versus SPY and labels that mixed purchases and sales. This phase checks whether that was caused by the benchmark, the labels, or the test design.

## Steps and runtimes

| Step | What | Output | Runtime |
|---:|---|---|---:|
| 1 | `returns.py --tables trades`: adds the equal-weighted and market-model benchmarks | `full/gold/trade_returns`, 1,209,950 rows (same rows, new columns) | 7m 10s |
| 2 | `export_mr_input.py --by-code`: key = `owner_cik_P` / `owner_cik_S` | `full/mr_input_ps`, 438,732 lines, 89,701 keys | 3m 00s |
| 3 | Hadoop Streaming, same mapper/reducer, `MIN_YEAR=2015` (`job_1788279331828_14538`) | `full/routine_ps`, 218,439 labels | 0m 48s |
| 4 | `checks/routine_summary.py _ps`: Spark SQL recheck | **0 mismatches** of 218,439 | 0m 43s |
| 5 | `analysis/replication_5b.py`: portfolios and trade-level tests | `~/iw_phase5b/` on the master | 3m 45s |

No step failed. Each Spark log has only the usual harmless GCS "Ignoring exception … already exists" INFO line.

## 1. New benchmarks (in `trade_returns`)

**`ar_ew_20` / `ar_ew_60`: versus an equal-weighted market index.**
- **How it's built:** each trading day, the index's return is the plain average of every `silver_prices` ticker's daily return, skipping stocks whose previous close was under $1 and any daily return beyond ±50%. The daily averages are chained into an index.
- **Coverage:** 2,765 of 2,766 days have a return (the first day has none). There are typically 5,674 stocks per day (3,810–9,950).
- **Level:** the index ends at **1.53** after 11 years. The average stock lagged SPY by a wide margin, which is why ar_ew is higher than ar vs SPY for the same trades.

**`ar_mm_20` / `ar_mm_60`: market model versus SPY.**
- **Formula:** `ret_k − (α·k + β·spy_ret_k)`.
- **Fit:** α and β come from an OLS of the stock's daily returns on SPY's daily returns over trading days −250 to −30 before day 0, with at least 120 days required. They're computed for every (ticker, day) from rolling sums in one pass.
- **Coverage:** β is available for 830,937 trades; median 1.09, middle 50% between 0.81 and 1.42.
- **Hand check:** for a 2022 AAPL trade, the job and a direct numpy fit agree exactly (α = −0.000027, β = 1.3723, n = 221, `ar_mm_60` = 0.012156). `ar_ew_60` also equals `ret_60 − ew_ret_60`.

| All trades (raw, not winsorized) | n | mean | median | p5 | p95 |
|---|---:|---:|---:|---:|---:|
| `ar_20` (vs SPY) | 881,448 | +0.24% | −0.33% | −18.8% | +20.1% |
| `ar_ew_20` | 881,448 | +0.94% | +0.32% | −17.6% | +20.5% |
| `ar_mm_20` | 823,127 | −0.97% | −0.99% | −22.1% | +19.1% |
| `ar_60` (vs SPY) | 865,710 | +0.17% | −1.73% | −32.7% | +36.2% |
| `ar_ew_60` | 865,710 | +2.33% | +0.35% | −30.0% | +37.7% |
| `ar_mm_60` | 808,400 | −3.42% | −3.62% | −45.2% | +35.8% |

**Why `ar_mm` is negative on average:** the market model extrapolates the pre-trade alpha forward. Insiders often sell after a run-up, so the estimated α is positive and the expected return is too high, which makes `ar_mm` negative. This is a known weakness of using α estimated just before the event. A common variant sets α = 0.

## 2. Separate labels for purchases and sales

The same MapReduce rule now runs per (insider, trade type). A seller's routine schedule no longer labels their occasional purchase, and the other way round.

| Code | Labeled insider-years 2018–2025 (routine + opportunistic) | routine | opportunistic | Per year |
|---|---:|---:|---:|---|
| P | 6,233 | 2,430 | 3,803 | 239–355 routine, 390–568 opportunistic |
| S | 24,167 | 10,282 | 13,885 | 1,179–1,486 routine, 1,437–2,104 opportunistic |

Labels on the 2018–2025 trades in `trade_returns`:

| Code | routine | opportunistic | insufficient_history |
|---|---:|---:|---:|
| P | 36,169 | 22,105 | 166,173 |
| S | 142,742 | 90,901 | 443,132 |

Requiring three years of *purchases* removes most buyers: only about 1 in 4 purchase trades (58,274 of 224,447) can be labeled.

## 3. Calendar-time portfolios

How the portfolios work:
- **Formation:** each month from January 2018 to November 2025, take the distinct stocks that opportunistic (or routine) insiders bought (or sold) that month, using `label_p` for purchases and `label_s` for sales.
- **Holding:** hold them, equally weighted, for the next calendar month (February 2018 to December 2025, 95 months).
- **Returns:** a stock's monthly return is its last close of the month ÷ last close of the previous month − 1, with the previous close at least $1, minus the equal-weighted market's return for that month.
- **t-statistics:** Newey-West with 3 lags.

### Calendar-time portfolios, 2018–2025 (monthly, vs equal-weighted market)

| P/S | Portfolio | Months | Avg stocks | Mean monthly excess return | NW t (lag 3) |
|---|---|---:|---:|---:|---:|
| P | routine | 95 | 44 | +0.66% | 2.63 |
| P | opportunistic | 95 | 45 | +0.65% | 2.14 |
| P | **opportunistic − routine** | 95 | – | **−0.00%** | **−0.01** |
| S | routine | 95 | 198 | +0.79% | 3.36 |
| S | opportunistic | 95 | 212 | +0.68% | 4.23 |
| S | **opportunistic − routine** | 95 | – | **−0.10%** | **−0.53** |

Monthly long-short spread summed by year (holding month):

| Year | P: opportunistic − routine | S: opportunistic − routine |
|---|---:|---:|
| 2018 | +20.5% | −2.3% |
| 2019 | +6.2% | −3.1% |
| 2020 | −2.2% | −3.5% |
| 2021 | −2.1% | +9.1% |
| 2022 | +1.5% | +10.4% |
| 2023 | −1.1% | −10.1% |
| 2024 | −25.0% | −7.4% |
| 2025 | +1.9% | −3.0% |

The long-short spread is positive in 51.6% of months for P and 47.4% for S.

![Cumulative opportunistic − routine spreads](phase5b_chart.png)

## 4. Trade-level comparison (Phase 5a method, new benchmarks and labels)

- **Sample:** trades from 2018–2025 labeled routine or opportunistic for their own trade type, giving **291,917 trades by 11,840 insiders**.
- **Winsorizing:** all six abnormal returns are winsorized at the 1st/99th percentile within this sample.
- **Statistics:** opportunistic − routine, with 95% CIs from a bootstrap that resamples insiders (1,000 draws, seed 42), plus a trade-level Mann-Whitney U p-value. As in 5a, the Mann-Whitney p treats trades as independent, so it overstates significance.

### Trade level: opportunistic − routine, separate labels (label_p / label_s)

| P/S | Horizon | n routine (insiders) | n opp. (insiders) | mean routine | mean opp. | Δ mean [95% CI] | median routine | median opp. | Δ median [95% CI] | MWU p |
|---|---|---|---|---|---|---|---|---|---|---|
| P | +20d | 26,300 (696) | 13,808 (1,309) | +1.27% | +0.83% | −0.43% [−2.10%, +0.89%] | −0.17% | +0.10% | +0.27% [−0.83%, +1.11%] | 0.730 |
| P | +60d | 25,704 (689) | 13,530 (1,299) | +1.36% | −0.02% | −1.37% [−4.35%, +1.78%] | −1.46% | −1.75% | −0.29% [−2.98%, +1.65%] | 6.4e-06 |
| P | ew +20d | 26,300 (696) | 13,808 (1,309) | +2.13% | +1.70% | −0.43% [−1.83%, +0.84%] | +0.84% | +1.15% | +0.31% [−0.64%, +1.16%] | 0.932 |
| P | ew +60d | 25,704 (689) | 13,530 (1,299) | +4.11% | +2.43% | −1.68% [−4.53%, +1.27%] | +1.77% | +0.99% | −0.77% [−3.07%, +1.11%] | 4.1e-11 |
| P | mm +20d | 25,639 (674) | 12,795 (1,273) | +1.06% | +0.68% | −0.38% [−1.64%, +0.74%] | +0.19% | +0.25% | +0.05% [−0.92%, +0.97%] | 0.255 |
| P | mm +60d | 25,067 (670) | 12,520 (1,262) | +1.44% | +0.44% | −1.00% [−3.88%, +1.35%] | +0.24% | −0.03% | −0.27% [−2.81%, +2.04%] | 9.7e-04 |
| S | +20d | 123,899 (3,806) | 78,831 (5,899) | −0.38% | −0.26% | +0.12% [−0.43%, +0.64%] | −0.59% | −0.46% | +0.13% [−0.31%, +0.60%] | 0.004 |
| S | +60d | 120,200 (3,798) | 77,550 (5,880) | −1.31% | −0.77% | +0.54% [−0.55%, +1.61%] | −1.94% | −1.67% | +0.27% [−0.75%, +1.32%] | 7.1e-11 |
| S | ew +20d | 123,899 (3,806) | 78,831 (5,899) | +0.51% | +0.58% | +0.07% [−0.47%, +0.61%] | +0.32% | +0.40% | +0.08% [−0.41%, +0.52%] | 0.002 |
| S | ew +60d | 120,200 (3,798) | 77,550 (5,880) | +1.30% | +2.00% | +0.70% [−0.40%, +1.91%] | +0.66% | +1.14% | +0.48% [−0.57%, +1.91%] | 1.5e-19 |
| S | mm +20d | 123,663 (3,801) | 78,374 (5,880) | −1.66% | −1.73% | −0.07% [−0.77%, +0.62%] | −1.54% | −1.36% | +0.17% [−0.30%, +0.65%] | 0.290 |
| S | mm +60d | 119,971 (3,794) | 77,100 (5,861) | −5.32% | −5.25% | +0.07% [−1.97%, +1.77%] | −4.42% | −4.41% | +0.01% [−1.62%, +1.27%] | 0.026 |

## Conclusion vs Phase 5a (plain English)

**The upgrades don't change the answer.** With a better benchmark, separate labels for buying and selling, and the standard portfolio test, opportunistic insiders still don't beat routine insiders in 2018–2025.

**Portfolios** (the test the original study used)
- **Purchases:** the opportunistic − routine spread is **−0.00% a month (t = −0.01)**.
- **Sales:** the spread is **−0.10% a month (t = −0.53)**. That's the expected sign for sales, but far from significant.
- **The yearly pattern** explains why the average is zero. Opportunistic purchases did beat routine ones by about 26 percentage points over 2018–2019, consistent with the classic result. The spread was then flat from 2020 to 2023, and 2024 alone erased it (−25.0%). An effect that appears in two years out of eight isn't one to rely on.

**Trade level**
- **None of the 24 differences** (2 trade types × 6 return measures × mean/median) has a 95% CI that excludes zero.
- **Mann-Whitney p-values** look significant in several cells, but they treat 290k trades as independent. Most of those cells also show opportunistic sales doing *better* than routine ones, the wrong direction.

**Better benchmarks change the level, not the comparison**
- **Raw level:** against the equal-weighted market, insider-traded stocks do *better* afterwards: group medians of +0.3% to +1.8% across the 20- and 60-day horizons, vs mostly negative medians against SPY. Phase 5a's negative numbers were mostly a benchmark effect: these stocks are smaller than SPY's, and small stocks lagged.
- **Market model:** returns are lower again because of the alpha extrapolation explained above.
- **Routine vs opportunistic:** the difference is about the same under all three benchmarks: small and not significant.

**Something that does show up:** stocks that insiders *buy* earn about **+0.65% a month** above the equal-weighted market whether the buyer is routine (t = 2.63) or opportunistic (t = 2.14). Stocks insiders *sell* also beat that market (+0.68% to +0.79% a month, t = 3.4–4.2). So in this period, being an insider-traded stock goes with higher returns than the average stock, regardless of label or direction. That points to a characteristic of these stocks, such as size, liquidity, or not being penny stocks, rather than insider information. A size-matched benchmark (`FUTURE_WORK.md`) is the next control to add.

**What this means for InsiderWatch**
- **Phases 5a and 5b agree:** the routine/opportunistic label separates informative trades poorly in 2018–2025, even with separate labels and better benchmarks.
- **Scoring:** keep the label's weight in `rule_score` small, or replace it with `label_p` / `label_s` (more precise, but they cover fewer purchases). The direction-matched material 8-K stays the main signal.
- **Not yet tested:** whether purchases alone have value as an alert signal, given the +0.65% a month above the equal-weighted market. That would need a size-matched control first.
