# Phase 3 run: ticker fix, price flags, 8-K events, abnormal returns

Run on 2026-12-05 on `nyu-dataproc-m`.

| Step | Job | Mode | Output |
|---|---|---|---|
| 1 | `jobs/ingest_clean.py --quarters 2021q1,…,2025q4 --tables trades` | local[4], 1600m | `silver/silver_trades`: 574,040 rows |
| 1 | `jobs/checks/price_coverage.py` | local[4] | match rates (below) |
| 2 | `jobs/build_events.py` | local[4] | `silver/silver_events`: 799,577 rows (16.6 MB) |
| 3 | `jobs/returns.py --tables events` | local[4] | `gold/event_returns`: 430,401 rows (45.3 MB) |
| 4 | `jobs/returns.py --tables trades` | **YARN** (4 × 4g executors) | `gold/trade_returns`: 563,787 rows (53.9 MB) |
| check | `jobs/checks/returns_verify.py` | YARN | hand recomputation (below) |

On YARN: the first local trades-returns run failed on typo dates before 1582. After that was fixed, the second local run was killed by the master's 3 GiB per-user memory cap (exit 137), so step 4 ran on YARN.

## 1. silver_trades: ticker fix and price flags

### Ticker matching

Per issuer CIK, every SEC-map ticker is tried first (in SEC order), then every `issuer_symbol` the issuer filed with (most used first). The first candidate with prices in `silver_prices` wins.

| | Before (Phase 2) | After |
|---|---:|---:|
| Trades with null `ticker` | 3,613 | **3,208** |
| Distinct trade tickers found in `silver_prices` | 4,115 / 6,483 (63.5%) | **4,131 / 6,305 (65.5%)** |
| Trades with a price on `trans_date` | 83.7% | **83.9%** |
| Trades with a price within ±3 days | 84.0% | **84.2%** |
| Unmatched tickers (trades) | 2,368 (84,389) | 2,174 (83,415) |

| `ticker_source` | Trades |
|---|---:|
| sec_map | 496,022 |
| issuer_symbol | 74,810 (5,486 of these have a close on `trans_date`) |
| null | 3,208 |

- **MGP Ingredients fixed:** its trades now use MGPI (382 trades, all priced) instead of CASK.
- **Why the gain is small:** most unmatched tickers simply have no file in the Stooq zip (see `phase1_prices_coverage.md`).

### price_flag

| `price_flag` | Trades | Rule |
|---|---:|---|
| ok | 416,647 | Within 50% of the close |
| split_adjusted | 58,002 | More than 50% off, but price / close is within 10% of a split factor (2 … 100 or 1/2 … 1/100) |
| price_outlier | **6,832** | More than 50% off and not a split factor |
| value_outlier | **220** | `value` > $1B (checked first) |
| no_close | 92,339 | No Stooq close for the ticker on `trans_date` (weekend date, or no prices) |

**Change from the spec: the `split_adjusted` value.** Under the spec as written ("price_outlier if more than 50% off"), 64,834 trades would have been flagged. The extra flag was added because:
- **Stooq closes are split-adjusted.** NVDA closes at $122 on 2024-06-07, while it actually traded around $1,200 before its 10-for-1 split.
- **The mismatches cluster at split factors:** GOOGL ≈ 20, AMZN ≈ 20, MSTR ≈ 10, NFLX ≈ 10, ANET ≈ 4, TSLA ≈ 3, DNA ≈ 1/40.
- **The trade prices are correct.** Excluding these trades would have dropped most mega-cap insider trades from `trade_returns`, and their returns use adjusted closes anyway.

To restore the literal spec, treat `split_adjusted` as `price_outlier`.

Limits of the flags:
- **Large real trades in `value_outlier`:** NDAQ, where a 10% owner sold 31M shares at $58 (≈ $1.8B), is a real block sale, not a typo.
- **Stacked splits in `price_outlier`:** DVLT is at 1/14,917 of the adjusted close, which looks like several reverse splits combined, beyond the factor list.

### 5 sample rows: one per flag, plus MGPI

| ticker | source | issuer | role | code | trans_date | shares | price | close | price_vs_close | split_factor | price_flag |
|---|---|---|---|---|---|---:|---:|---:|---:|---:|---|
| TWST | sec_map | Twist Bioscience Corp | director | S | 2023-02-09 | 1,732 | 26.46 | 24.67 | +7.3% | – | ok |
| FGC | sec_map | FG Financial Group, Inc. | officer | P | 2021-09-15 | 10,000 | 25.10 | 661.25 | −96.2% | 1/24 | split_adjusted |
| DVLT | sec_map | Summit Wireless Technologies, Inc. | officer | P | 2021-11-29 | 10,000 | 1.80 | 26,850.00 | −99.99% | – | price_outlier |
| NDAQ | sec_map | NASDAQ, INC. | 10% owner | S | 2024-03-22 | 31,000,000 | 58.00 | 61.63 | −5.9% | – | value_outlier |
| WTRH | issuer_symbol | Waitr Holdings Inc. | director | S | 2021-09-08 | 836,282 | 1.10 | – | – | – | no_close |
| MGPI | sec_map | MGP INGREDIENTS INC | director | S | 2021-02-01 | 6,062 | 57.74 | 58.35 | −1.0% | – | ok |

## 2. silver_events

Every 8-K and 8-K/A in `raw/form_idx` (44 quarters, 2015–2025), joined to item codes from `raw/submissions` on (`cik`, `accession_number`). Overflow submissions files take the CIK from `_file`.

| Metric | Value |
|---|---:|
| Rows | **799,577** |
| With item codes | 799,577 (100%) |
| With a ticker | 474,960 (59.4%) |
| Ticker has prices | **430,401 (53.8%)** |
| `ticker_source` | sec_map 471,965 · submissions 2,995 · null 324,617 |

The events without a ticker are mostly filers with no listed common stock (trusts, private debt issuers, funds, ABS vehicles).

| Year | 8-K | 8-K/A |
|---|---:|---:|
| 2015 | 76,407 | 2,280 |
| 2016 | 72,621 | 1,890 |
| 2017 | 70,785 | 2,426 |
| 2018 | 68,181 | 1,817 |
| 2019 | 66,427 | 1,734 |
| 2020 | 72,329 | 1,769 |
| 2021 | 74,563 | 1,871 |
| 2022 | 69,685 | 1,820 |
| 2023 | 72,028 | 1,796 |
| 2024 | 68,462 | 1,567 |
| 2025 | 67,651 | 1,468 |

Top items: 9.01 exhibits (605,529), 2.02 results (201,214), 8.01 other (199,699), 7.01 Reg FD (177,517), 5.02 officer/director changes (141,340), 1.01 material agreement (126,820).

### 5 sample rows

| cik | company | form | filing_date | accession_number | items | ticker | source | has_prices |
|---|---|---|---|---|---|---|---|---|
| 9326 | BALCHEM CORP | 8-K | 2025-10-21 | 0000009326-25-000019 | 2.02,9.01 | BCPC | sec_map | true |
| 9326 | BALCHEM CORP | 8-K | 2015-04-28 | 0001140361-15-016622 | 1.01,5.02,5.03,9.01 | BCPC | sec_map | true |
| 9326 | BALCHEM CORP | 8-K | 2015-06-18 | 0001140361-15-024696 | 5.07 | BCPC | sec_map | true |
| 9326 | BALCHEM CORP | 8-K | 2016-05-10 | 0001140361-16-064219 | 2.02,9.01 | BCPC | sec_map | true |
| 9326 | BALCHEM CORP | 8-K | 2016-08-08 | 0001140361-16-075120 | 2.02,9.01 | BCPC | sec_map | true |

## 3–4. Abnormal returns: method

- **Calendar:** SPY's 2,766 trading days. Day 0 is the event date, or the next trading day if the event fell on a weekend or holiday.
- **Abnormal return:** `ar_k = (close[k] / close[base] − 1) − (SPY close[k] / SPY close[base] − 1)`. This is market-adjusted; no beta is estimated.
- **Events:** the base is day −1, so the windows [0, +1], [0, +5] and [0, +20] include the filing-day reaction.
- **Trades:** the base is day 0 (the trade-day close), so the windows (0, +5], (0, +20] and (0, +60] measure what happens after the trade.
- **Missing closes:** a return is null if any close it needs is missing. Nothing is carried forward.

**Verification** (`jobs/checks/returns_verify.py`): the job's values match a hand recomputation from `silver_prices` to 6 decimals in all four cases:

| Case | Day 0 → base | ar values (job = hand) |
|---|---|---|
| AAPL 8-K, 2024-02-01, item 2.02 | day 0 2024-02-01, base 2024-01-31 | ar_1 −1.59%, ar_5 −1.07%, ar_20 −8.65% |
| GNLN 8-K filed on Good Friday 2025-04-18 | day 0 → Mon 2025-04-21 | ar_1 +13.8% |
| SONM trade on Saturday 2021-03-13 | day 0 → Mon 2021-03-15 | ar_5 −7.5% |
| NVDA trade 2021-01-04 | base 2021-01-04 | ar_5 +1.19%, ar_60 −6.00% |

## 3. event_returns

430,401 rows, one per event with a priced ticker. 21,240 have no abnormal return at all, because closes are missing around the event or the +20-day window runs past 2025-12-31.

**Materiality cutoff: |ar_5| ≥ 0.1659 (16.6%)**, the 90th percentile.

| material | Events |
|---|---:|
| true | 40,802 (10.0% of 407,823 with `ar_5`) |
| false | 367,021 |
| null (no `ar_5`) | 22,578 |

Distribution of abnormal returns:

| | n | mean | sd | p1 | p5 | p25 | median | p75 | p95 | p99 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| ar_1 | 408,360 | +0.10% | 13.4% | −25.2% | −11.8% | −2.8% | −0.15% | +2.4% | +11.5% | +27.7% |
| ar_5 | 407,823 | −0.01% | 17.9% | −33.3% | −16.9% | −4.6% | −0.39% | +3.5% | +16.2% | +39.5% |
| ar_20 | 405,237 | −0.25% | 25.5% | −49.5% | −27.5% | −8.2% | −1.12% | +5.6% | +25.9% | +67.6% |

Share flagged material, by item (items with more than 5,000 events): 3.02 unregistered equity sales 25.2%, 5.03 charter/bylaw changes 13.5%, 1.01 material agreement 12.8%, 2.02 results 12.2%, 2.01 acquisition 11.8%, 8.01 10.7%, 9.01 10.6%, 7.01 10.2%, 5.02 7.4%, 2.03 debt 7.0%.

The tails are wide. The p99 of `ar_20` is +67.6%, and some returns are below −100% (e.g. GNLN `ar_20` = −110%) because the abnormal return subtracts SPY from a return near −100%. These come from micro-caps and possibly from reverse splits Stooq didn't adjust for. Medians or winsorized means are safer than raw means.

### 5 sample rows (random, with `ar_20`)

| ticker | company | form | filing_date | day0 | items | ar_1 | ar_5 | ar_20 | material |
|---|---|---|---|---|---|---:|---:|---:|---|
| RMCF | Rocky Mountain Chocolate Factory, Inc. | 8-K | 2015-08-24 | 2015-08-24 | 8.01 | +5.46% | −0.82% | −2.81% | false |
| KLAC | KLA TENCOR CORP | 8-K | 2017-07-27 | 2017-07-27 | 2.02,9.01 | −6.19% | −11.60% | −8.46% | false |
| KFRC | KFORCE INC | 8-K | 2023-06-16 | 2023-06-16 | 8.01 | +4.36% | +5.34% | +9.44% | false |
| AVT | AVNET INC | 8-K | 2021-01-27 | 2021-01-27 | 2.02,9.01 | −5.75% | −5.67% | −3.31% | false |
| LVO | LiveOne, Inc. | 8-K | 2021-10-12 | 2021-10-12 | 5.03,9.01 | +8.06% | +10.45% | −24.25% | false |

## 4. trade_returns

563,787 rows: `silver_trades` minus the trades with a null ticker, `price_outlier` or `value_outlier`. By flag: ok 416,647, split_adjusted 58,002 and no_close 89,138. 89,070 rows have no abnormal return, mostly the no-price tickers.

| | n | mean | sd | p1 | p5 | p25 | median | p75 | p95 | p99 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| ar_5 | 474,237 | +0.07% | 8.7% | −19.6% | −11.1% | −3.4% | −0.21% | +2.9% | +11.4% | +25.1% |
| ar_20 | 467,469 | −0.50% | 16.1% | −37.0% | −21.8% | −7.6% | −1.17% | +5.1% | +21.5% | +47.3% |
| ar_60 | 451,725 | −2.00% | 29.5% | −55.2% | −38.3% | −15.8% | −3.93% | +8.2% | +36.9% | +85.5% |

By transaction code (P = purchase, S = sale):

| Code | mean ar_5 | mean ar_20 | mean ar_60 | median ar_5 | median ar_20 | median ar_60 |
|---|---:|---:|---:|---:|---:|---:|
| P | +2.07% | +2.07% | +1.90% | +0.74% | +0.10% | −2.16% |
| S | −0.39% | −1.09% | −2.91% | −0.41% | −1.47% | −4.39% |

| Code | Role | n (ar_20) | mean ar_20 | median ar_20 | mean ar_60 | median ar_60 |
|---|---|---:|---:|---:|---:|---:|
| P | 10% owner | 14,129 | +1.87% | +0.17% | −0.85% | −4.17% |
| P | director | 37,421 | +2.09% | +0.19% | +3.26% | −0.90% |
| P | officer | 33,562 | +2.20% | +0.03% | +1.78% | −2.46% |
| P | other | 2,237 | +1.36% | −0.04% | −1.37% | −2.75% |
| S | 10% owner | 30,219 | −2.78% | −2.38% | −4.48% | −5.59% |
| S | director | 83,758 | −1.32% | −1.56% | −3.37% | −4.62% |
| S | officer | 263,541 | −0.82% | −1.32% | −2.61% | −4.21% |
| S | other | 2,602 | −1.69% | −1.59% | +0.29% | −3.37% |

Purchases are followed by positive mean abnormal returns and sales by negative ones. The 60-day medians are negative for both, so the means are pulled up by a right tail of micro-cap winners. These are raw descriptive numbers: there are no controls for size, momentum or the overlap between windows, and the routine/opportunistic labels are not yet joined in.

### 5 sample rows (random, with `ar_60`)

| ticker | owner | role | code | trans_date | shares | price | price_flag | ar_5 | ar_20 | ar_60 |
|---|---|---|---|---|---:|---:|---|---:|---:|---:|
| COIN | Lutke Tobias | director | P | 2023-01-10 | 9,668 | 37.76 | ok | +15.9% | +55.5% | +37.0% |
| TKR | Patel Hansal N. | officer | S | 2022-11-01 | 391 | 72.82 | ok | +1.2% | −0.3% | +7.7% |
| CTKB | RA Capital Healthcare Fund LP | director | P | 2022-02-24 | 186,467 | 13.03 | ok | −0.1% | −26.6% | −17.7% |
| PIII | CPF III-A PT SPV, LLC | 10% owner | P | 2023-05-17 | 90,000 | 3.50 | split_adjusted | +19.9% | +11.4% | −53.7% |
| LWLG | Partridge Laila | director | S | 2025-10-02 | 10,000 | 4.11 | ok | +37.1% | +4.2% | −29.6% |

## Open issues (not fixed)

1. **`split_adjusted` is a deviation from the spec.** It is explained above. The literal spec's count would be 64,834 `price_outlier` trades.
2. **`value_outlier` catches some real block trades** (NDAQ, about $1.8B), not only typos.
3. **Price gaps from Stooq are unchanged:** delisted companies and some active names (EA, CFLT, …) have no prices, so about 16% of trades and 46% of 8-Ks have no return.
4. **Extreme returns in micro-caps and possible missed reverse-split adjustments.** Consider winsorizing returns, or requiring a minimum price or market cap, before modeling.
5. **Joint 8-K filings:** an 8-K listed under two CIKs produces two event rows. One example is a parent and its subsidiary issuer.
