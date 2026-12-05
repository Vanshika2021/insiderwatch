# Phase 1 check: silver_prices coverage and trade-to-price matching

Run on 2026-12-05 on `nyu-dataproc-m` with `jobs/checks/price_coverage.py` (`local[4]`, client, 1600m, about 3.3 minutes). Inputs are `silver_prices` (2015–2025) and `silver_trades` (2021q1–2025q4, 574,040 rows).

Definitions:
- **Full coverage:** the ticker's first date is on or before 2015-01-09 and its last date is on or after 2025-12-24, i.e. it trades in both the first and the last week of the window.
- **Years covered:** (last date − first date) / 365.25.
- **Near:** the closest trading day within ±3 calendar days of `trans_date`.

## SPY row count

**2,766 rows**, from 2015-01-02 to 2025-12-31. This matches the expected ~2,766 (11 years × ~251.5 trading days).

## Per-ticker coverage

| Metric | Value |
|---|---:|
| Tickers | 10,869 |
| Rows | 17,296,637 |
| Full 2015–2025 coverage | **3,912** (36.0%) |
| Full coverage and at least 95% of SPY's 2,766 days | 3,761 (34.6%) |
| Median trading days per year of coverage | 251.3 |

Years covered:

| Years | Tickers | Share |
|---|---:|---:|
| 0–1 | 1,457 | 13.4% |
| 1–3 | 1,736 | 16.0% |
| 3–5 | 1,533 | 14.1% |
| 5–8 | 1,393 | 12.8% |
| 8–11 | 4,750 | 43.7% |

Spotlight tickers:

| Ticker | First date | Last date | Rows |
|---|---|---|---:|
| SPY | 2015-01-02 | 2025-12-31 | 2,766 |
| AAPL | 2015-01-02 | 2025-12-31 | 2,766 |
| AEP | 2015-01-02 | 2025-12-31 | 2,766 |
| UNM | 2015-01-02 | 2025-12-31 | 2,766 |

All four have every SPY trading day. The 1,457 tickers with under a year of data are mostly recent IPOs or ETFs.

## Trade-to-price match

Base: the 573,731 trades with `trans_date` in 2015–2025. The other 309 have typo dates. 3,613 trades have a null `ticker` and can't match.

| Metric | Value |
|---|---:|
| Distinct trade tickers found in `silver_prices` | **4,115 of 6,483 (63.5%)** |
| Trades with a price on `trans_date` | 480,495 (83.7%) |
| Trades with a price within ±3 days | **481,894 (84.0%)** |
| Trade value with a price on `trans_date`, excluding outliers | 86.1% |
| Trade value with a price within ±3 days, excluding outliers | **86.5%** (of $1,119.4B) |
| Trade value with a price within ±3 days, all trades | 11.9% (of $35,034,448.8B) |

Distance to the matched price, in days:

| Days | Trades |
|---:|---:|
| 0 | 480,495 |
| 1 | 1,135 |
| 2 | 192 |
| 3 | 72 |

How to read these numbers:
- **Ticker vs trade rates:** only 63.5% of tickers match, but 84% of trades do. The unmatched tickers are mostly small or delisted names with few trades.
- **Dollar value:** the "all trades" figure is meaningless. 220 trades with `value` over $1B, filers' entry errors where a total was entered as the price, add up to about $35 quadrillion. The "excluding outliers" rows drop trades with `value` over $1B.
- **Date matching:** almost every match is on the exact date. The ±3-day window adds only 0.3 points.

## Top 20 unmatched tickers by trade count

These tickers appear in `silver_trades` but never in `silver_prices`. There are 2,368 such tickers, covering 84,389 trades.

| Ticker | Trades | First trade | Last trade | Issuer | Likely cause |
|---|---:|---|---|---|---|
| ALTR | 945 | 2019-03-12 | 2025-03-18 | Altair Engineering Inc. | Acquired 2025, delisted |
| VPLM | 934 | 2020-03-05 | 2025-09-22 | Voip-pal.com Inc | OTC, not in Stooq US |
| NARI | 776 | 2020-06-22 | 2025-01-06 | Inari Medical, Inc. | Acquired 2025, delisted |
| SWAV | 664 | 2020-08-26 | 2024-03-26 | Shockwave Medical, Inc. | Acquired 2024, delisted |
| EA | 542 | 2021-01-04 | 2025-12-15 | ELECTRONIC ARTS INC. | **Missing from Stooq zip; insiders still filing in late 2025** |
| CFLT | 516 | 2021-11-08 | 2025-12-23 | Confluent, Inc. | **Missing from Stooq zip; insiders still filing in late 2025** |
| MODN | 492 | 2021-01-12 | 2024-05-23 | MODEL N, INC. | Acquired 2024, delisted |
| ONTF | 473 | 2021-02-03 | 2025-12-17 | ON24 INC. | Missing from Stooq zip |
| NUVL | 467 | 2021-08-02 | 2025-12-08 | Nuvalent, Inc. | **Missing from Stooq zip; insiders still filing in late 2025** |
| DOGP | 425 | 2020-05-08 | 2025-11-17 | Cannabis Sativa, Inc. | OTC |
| TTSH | 414 | 2020-08-26 | 2025-06-20 | TILE SHOP HOLDINGS, INC. | Missing from Stooq zip |
| SRLP | 402 | 2020-11-02 | 2022-11-01 | Sprague Resources LP | Acquired 2022, delisted |
| SEMR | 399 | 2021-03-29 | 2025-12-16 | SEMrush Holdings, Inc. | Missing from Stooq zip |
| CWAN | 390 | 2021-09-28 | 2025-12-17 | Clearwater Analytics Holdings, Inc. | **Missing from Stooq zip; insiders still filing in late 2025** |
| AKRO | 383 | 2021-01-04 | 2025-10-10 | Akero Therapeutics, Inc. | **Missing from Stooq zip; insiders still filing in late 2025** |
| CASK | 382 | 2021-01-04 | 2025-12-10 | MGP INGREDIENTS INC | SEC map lists CASK first and MGPI second for this CIK; Stooq has `mgpi` |
| LLAP | 381 | 2022-06-24 | 2023-06-23 | Terran Orbital Corp | Acquired 2024, delisted |
| APLS | 348 | 2021-01-04 | 2025-12-16 | Apellis Pharmaceuticals, Inc. | **Missing from Stooq zip; insiders still filing in late 2025** |
| STGC | 346 | 2022-06-30 | 2025-11-07 | STARTENGINE CROWDFUNDING, INC. | Not exchange-listed |
| MORF | 344 | 2020-11-17 | 2024-07-08 | Morphic Holding, Inc. | Acquired 2024, delisted |

All 20 were checked against `d_us_txt.zip`: none has a `.us.txt` file. The "likely cause" text beyond that (acquired, OTC) comes from what I know about these companies and has not been verified against a listings source.

## Findings (not fixed)

1. **Stooq appears to drop delisted tickers.** Companies acquired before the download (ALTR, NARI, SWAV, MODN, MORF, LLAP, SRLP) have no prices at all. Any event study on insider trades will lose these trades, which biases results toward survivors.
2. **The Stooq bulk zip is missing some active tickers** (insiders still filing Form 4s in late 2025). EA, CFLT, NUVL, APLS, CWAN and AKRO have no `.us.txt` file anywhere in `d_us_txt.zip`. Mega-caps (MSFT, NVDA, AMZN, GOOGL, META, INTC, CSCO, ADBE) are present, and no folder looks truncated: `nasdaq stocks` has 2,000 + 2,000 + 654 files. So the gap is in Stooq's file, not in our load. Fixing it needs per-ticker downloads or a second price source.
3. **First-listed SEC ticker can miss the price.** `ingest_clean.py` keeps the first ticker the SEC map lists for each CIK. For CIK 835011 (MGP Ingredients, now listed in the SEC map as "SEMPREON, INC"), that is CASK, but Stooq only has `mgpi`, which the map lists second. This costs 382 trades. A fix is to try every SEC ticker for the CIK, plus `issuer_symbol`, and keep the one that has prices.
4. **`value` outliers** (from the Phase 2 notes) need a cap before any dollar-weighted metric.
