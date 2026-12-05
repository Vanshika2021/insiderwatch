# Phase 4 run: alerts (trade → next 8-K, rule_score, ml_score, strong alerts)

Run on 2026-12-05 on YARN: `jobs/alerts.py` (4 executors × 4g, 2 cores), then `jobs/checks/alerts_summary.py`. This is the second run, with the Phase 4 fixes. The first run's numbers are kept for comparison where they changed.

| Output | Rows | Size |
|---|---:|---:|
| `gold/alerts`: one per `trade_returns` trade (`price_outlier` and `value_outlier` excluded) | **563,787** | 47.8 MB |
| `gold/alerts_by_filing`: one per (`owner_cik`, `issuer_cik`, `accession_number`) | **256,426** | 21.9 MB |

The cluster has no scikit-learn, pandas or pyarrow. They were installed with `pip --target` into `~/iw_pylibs` on the master and shipped to the executors as `~/iw_pylibs.zip` with `--archives`. An import check passed on all three worker hosts (sklearn 1.5.2, pandas 2.2.3, pyarrow 17.0.0). Columns and weights are in `SCHEMA.md`.

## Fixes in this run

| Fix | Effect |
|---|---|
| ML size feature is one-sided: `log2(max(1, value / insider_median_value))` | Trades far *below* usual size no longer look unusual |
| ML only for `value` ≥ $10,000 (`ml_score` null otherwise) | 469,812 trades scored; 93,975 small trades not scored |
| Point-in-time `insider_median_value`: only the insider's trades dated strictly before `trans_date` | 63,541 trades have no prior history and are treated as neutral (`rs_size` = 0, size feature = 0) |
| `gold/alerts_by_filing` | One row per Form 4 filing with lots summed |
| `strong_alert` = `rule_score` ≥ 70 and `ml_score` ≥ 95 | **933 trades in 658 filings** |

## Links and labels (unchanged by the fixes)

| Metric | Trades |
|---|---:|
| Linked to an 8-K 1–30 trading days later | 369,038 (65.5%) |
| Linked 8-K is material | 41,836 (7.4%) |
| `direction_match` | 160,836 (28.5%) |
| Material **and** direction match | **22,062 (3.9%)** |

| `label` | Trades |
|---|---:|
| insufficient_history | 480,818 (85.3%) |
| routine | 54,551 (9.7%) |
| opportunistic | 28,418 (5.0%) |

Winsorization (1st / 99th percentile):

| Column | Lower | Upper |
|---|---:|---:|
| `ar_5` | −19.60% | +25.07% |
| `ar_20` | −36.99% | +47.30% |
| `ar_60` | −55.19% | +85.57% |
| `event_ar_5` | −30.86% | +40.90% |

## Score distributions

| Score | n | mean | sd | p1 | p5 | p25 | median | p75 | p95 | p99 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `rule_score` | 563,787 | 20.2 | 12.8 | 0 | 0 | 12.5 | 18.8 | 26.6 | 42.5 | 65.7 |
| `ml_anomaly` (raw) | 469,812 | 0.467 | 0.074 | 0.359 | 0.365 | 0.407 | 0.460 | 0.521 | 0.603 | 0.650 |
| `ml_score` (percentile) | 469,812 | 50.0 | 28.9 | 1 | 5 | 25 | 50 | 75 | 95 | 99 |

`rule_score` histogram:

| Bucket | Trades |
|---|---:|
| 0–9 | 92,473 |
| 10–19 | 209,661 |
| 20–29 | 172,321 |
| 30–39 | 56,010 |
| 40–49 | 13,003 |
| 50–59 | 9,078 |
| 60–69 | 8,763 |
| 70–79 | 2,165 |
| 80–89 | 277 |
| 90–99 | 32 |
| 100 | 4 |

Average contribution of each part to `rule_score`: role 12.4, proximity 5.9, size 2.4, event 1.9, history −0.2, 10b5-1 −2.4.

## Correlation and overlap

| | First run | **This run** |
|---|---:|---:|
| Correlation of `rule_score` and `ml_score` (ML-scored trades) | 0.11 | **0.17** |
| Overlap of the top-500 lists | 41 (8.2%) | **57 (11.4%)** |
| Top 500 by `rule_score` that are direction-matched material events | 500 (100%) | 500 (100%) |
| Top 500 by `ml_score` that are direction-matched material events | 371 (74.2%) | 329 (65.8%) |
| Top 20 by `ml_score` that are direction-matched material events | 18 (90%) | 17 (85%) |
| Purchases (P) in the top 500, rule / ML | 131 / 424 | 142 / 343 |

## Top 20 by rule_score (trade level)

Value and the prior median are in USD. `Event ar_5` is the linked 8-K's 5-day abnormal return (winsorized). All 20 rows are direction-matched material events, opportunistic, and not under a 10b5-1 plan.

| # | Owner | Role | Issuer (ticker) | Date | P/S | Value | Prior median | Event items | Days | Event ar_5 | Rule | ML |
|---:|---|---|---|---|---|---:|---:|---|---:|---:|---:|---:|
| 1 | MARSHALL ALLAN | officer | Upexi (UPXI) | 2025-04-17 | P | 1,500,001 | 20,483 | 7.01,8.01,9.01 | 1 | +40.9% | 100.0 | 100.0 |
| 2 | MARSHALL ALLAN | officer | Upexi (UPXI) | 2025-07-11 | P | 799,998 | 20,483 | 8.01,9.01 | 1 | +40.9% | 100.0 | 99.99 |
| 3 | Liuzza Nicholas Reyland JR | officer | Beeline Holdings (BLNE) | 2025-06-13 | P | 71,588 | 700 | 1.01,3.02,9.01 | 1 | +40.9% | 100.0 | 100.0 |
| 4 | Altman Peter | officer | BioCardia (BCDA) | 2025-09-19 | P | 60,000 | 1,760 | 8.01,9.01 | 1 | +20.7% | 100.0 | 99.97 |
| 5 | Altman Peter | officer | BioCardia (BCDA) | 2025-06-30 | P | 50,120 | 1,760 | 3.02,8.01,9.01 | 2 | +19.7% | 99.5 | 99.95 |
| 6 | Moran Kyle | officer | Wave Life Sciences (WVE) | 2025-12-08 | S | 900,000 | 39,305 | 1.01,7.01,8.01,9.01 | 3 | −21.6% | 99.0 | 99.42 |
| 7 | Moran Kyle | officer | Wave Life Sciences (WVE) | 2025-12-08 | S | 792,000 | 39,305 | (same) | 3 | −21.6% | 99.0 | 99.35 |
| 8 | Moran Kyle | officer | Wave Life Sciences (WVE) | 2025-12-08 | S | 750,000 | 39,305 | (same) | 3 | −21.6% | 99.0 | 99.36 |
| 9 | Moran Kyle | officer | Wave Life Sciences (WVE) | 2025-12-08 | S | 660,000 | 39,305 | (same) | 3 | −21.6% | 99.0 | 99.30 |
| 10 | Strobo Robert | officer | Paysign (PAYS) | 2025-08-04 | S | 188,034 | 15,602 | 2.02,9.01 | 1 | −25.8% | 98.47 | 99.60 |
| 11 | EVANS GARY C | officer | US Antimony (UAMY) | 2024-12-10 | P | 290,000 | 27,679 | 5.02,7.01,8.01,9.01 | 1 | +32.2% | 97.71 | 99.98 |
| 12 | Mastrangelo Joe | officer | Eos Energy (EOSE) | 2025-05-16 | S | 1,854,834 | 74,825 | 5.02,9.01 | 6 | −30.9% | 97.5 | 99.87 |
| 13 | EVANS GARY C | officer | US Antimony (UAMY) | 2025-09-26 | P | 613,000 | 27,679 | 7.01,9.01 | 6 | +40.9% | 97.5 | 99.99 |
| 14 | Moss David J | officer | Inmune Bio (INMB) | 2024-04-19 | P | 149,993 | 22,840 | 1.01,8.01,9.01 | 1 | +38.5% | 95.18 | 99.98 |
| 15 | Young Donald R | officer | Aspen Aerogels (ASPN) | 2024-05-29 | S | 5,192,797 | 310,291 | 7.01,9.01 | 11 | −17.9% | 95.0 | 99.17 |
| 16 | MIDDLETON FRED A | director | CalciMedica (CALC) | 2024-01-23 | P | 900,417 | 19,600 | 1.01,2.02,3.02,7.01,8.01,9.01 | 1 | +33.2% | 95.0 | 100.0 |
| 17 | MIDDLETON FRED A | director | CalciMedica (CALC) | 2024-01-23 | P | 719,546 | 19,600 | (same) | 1 | +33.2% | 95.0 | 100.0 |
| 18 | Hayes Robert Michael | director | Sharps Technology (SKYA) | 2025-08-22 | P | 641,000 | 1,590 | 1.01,3.02,5.02,5.03,5.07,7.01,8.01,9.01 | 1 | +40.9% | 95.0 | 100.0 |
| 19 | Salkind Gene | director | Upexi (UPXI) | 2025-04-17 | P | 550,002 | 8,004 | 7.01,8.01,9.01 | 1 | +40.9% | 95.0 | 100.0 |
| 20 | MIDDLETON FRED A | director | CalciMedica (CALC) | 2024-01-23 | P | 535,301 | 19,600 | (same) | 1 | +33.2% | 95.0 | 100.0 |

## Top 20 by ml_score (trade level, scored trades only)

`ml_score` is rounded to 2 decimals, so all 20 tie at 100.0. They are listed by value, descending. None is under a 10b5-1 plan.

| # | Owner | Role | Issuer (ticker) | Date | P/S | Value | Prior median | Event items | Days | Event ar_5 | Material / dir. match | Label | Rule | ML |
|---:|---|---|---|---|---|---:|---:|---|---:|---:|---|---|---:|---:|
| 1 | RA Capital Healthcare Fund LP | director | Janux Therapeutics (JANX) | 2024-10-18 | P | 53,700,000 | 3,182,638 | 7.01,8.01,9.01 | 30 | +36.0% | yes / yes | routine | 55.5 | 100.0 |
| 2 | COMMODORE CAPITAL LP | 10% owner | Vera Therapeutics (VERA) | 2024-01-10 | S | 18,900,000 | 83,705 | 7.01,8.01,9.01 | 10 | +40.9% | yes / **no** | opportunistic | 55.5 | 100.0 |
| 3 | Alrajhi Turki Saleh A. | 10% owner | Children's Place (PLCE) | 2024-02-12 | P | 14,260,309 | 98,562 | 5.01,8.01,9.01 | 3 | +38.5% | yes / yes | insufficient_history | 74.0 | 100.0 |
| 4 | Levinson Sam | 10% owner | Sonida Senior Living (SNDA) | 2024-02-01 | P | 10,000,004 | 48,399 | 1.01,3.02,8.01,9.01 | 3 | +28.8% | yes / yes | opportunistic | 89.0 | 100.0 |
| 5 | DOAK MICHAEL | director | TWFG (TWFG) | 2024-07-19 | P | 9,999,995 | 63,245 | 2.02 | 27 | +17.4% | yes / yes | opportunistic | 82.0 | 100.0 |
| 6 | CRANDELL KEITH | 10% owner | Prime Medicine (PRME) | 2025-08-01 | P | 9,999,990 | 445,600 | 5.02,5.07 | 2 | −24.9% | yes / **no** | opportunistic | 59.5 | 100.0 |
| 7 | BAKER JULIAN | 10% owner | Celcuity (CELC) | 2025-09-08 | P | 8,518,679 | 258,427 | 7.01,8.01,9.01 | 30 | +40.9% | yes / yes | opportunistic | 75.5 | 100.0 |
| 8 | ADAR1 Partners, LP | 10% owner | Keros Therapeutics (KROS) | 2025-04-09 | P | 5,165,000 | 35,619 | 1.01,3.03,5.03,8.01,9.01 | 1 | +40.3% | yes / yes | insufficient_history | 75.0 | 100.0 |
| 9 | McBirney Collin | other | NerdWallet (NRDS) | 2024-10-22 | P | 4,676,824 | 113,468 | 2.02,7.01,9.01 | 5 | +36.3% | yes / yes | opportunistic | 83.0 | 100.0 |
| 10 | Topline Capital Partners, LP | 10% owner | NerdWallet (NRDS) | 2024-10-22 | P | 4,676,824 | 113,468 | 2.02,7.01,9.01 | 5 | +36.3% | yes / yes | opportunistic | 88.0 | 100.0 |
| 11 | Opaleye Management Inc. | 10% owner | Codexis (CDXS) | 2024-09-20 | P | 3,040,100 | 25,000 | 2.02,9.01 | 29 | +27.5% | yes / yes | routine | 51.0 | 100.0 |
| 12 | Chan Heng Fai Ambrose | director | HWH International (ESYN) | 2024-11-25 | P | 2,999,999 | 55,000 | 1.01,3.02,9.01 | 1 | +40.9% | yes / yes | routine | 70.0 | 100.0 |
| 13 | Williams Gregg | director | Vivani Medical (VANI) | 2025-09-15 | P | 1,650,001 | 4,494 | 8.01,9.01 | 2 | +21.3% | yes / yes | opportunistic | 94.5 | 100.0 |
| 14 | MARSHALL ALLAN | officer | Upexi (UPXI) | 2025-04-17 | P | 1,500,001 | 20,483 | 7.01,8.01,9.01 | 1 | +40.9% | yes / yes | opportunistic | 100.0 | 100.0 |
| 15 | BAGLEY EDWARD D | 10% owner | ClearOne (CLRO) | 2025-02-26 | P | 1,000,000 | 7,811 | 1.01,3.02,9.01 | 1 | +40.9% | yes / yes | insufficient_history | 75.0 | 100.0 |
| 16 | Turtle Creek Asset Management | 10% owner | JELD-WEN (JELD) | 2025-01-08 | P | 994,158 | 74,213 | 5.02 | 1 | +21.8% | yes / yes | opportunistic | 89.04 | 100.0 |
| 17 | MIDDLETON FRED A | director | CalciMedica (CALC) | 2024-01-23 | P | 900,417 | 19,600 | 1.01,2.02,3.02,7.01,8.01,9.01 | 1 | +33.2% | yes / yes | opportunistic | 95.0 | 100.0 |
| 18 | LYNCH THOMAS E | 10% owner | Alta Equipment (ALTG) | 2024-07-31 | P | 781,280 | 47,150 | 8.01,9.01 | 2 | −30.9% | yes / **no** | opportunistic | 59.5 | 100.0 |
| 19 | MIDDLETON FRED A | director | CalciMedica (CALC) | 2024-01-23 | P | 719,546 | 19,600 | (same) | 1 | +33.2% | yes / yes | opportunistic | 95.0 | 100.0 |
| 20 | Hayes Robert Michael | director | Sharps Technology (SKYA) | 2025-08-22 | P | 641,000 | 1,590 | 1.01,3.02,5.02,5.03,5.07,7.01,8.01,9.01 | 1 | +40.9% | yes / yes | opportunistic | 95.0 | 100.0 |

The tiny trades ($18–$362) that topped the first run are gone. The ML top 20 is now large trades, at 5–600× the insider's prior median, mostly by 10% owners and funds, and almost all before a material 8-K. Three of them go against the event's direction (VERA, PRME, ALTG). `rule_score` gives those only 10 event points.

## Top 20 strong alerts, grouped by filing

From `gold/alerts_by_filing` where `strong_alert`, sorted by max `rule_score`, then max `ml_score`, then total value. The 8-K shown is the one linked to the filing's highest-scoring lot.

| # | Owner | Role | Issuer (ticker) | First date | P/S | Lots | Total value | Event items | Days | Event ar_5 | Label | Max rule | Max ML |
|---:|---|---|---|---|---|---:|---:|---|---:|---:|---|---:|---:|
| 1 | MARSHALL ALLAN | officer | Upexi (UPXI) | 2025-04-17 | P | 1 | 1,500,001 | 7.01,8.01,9.01 | 1 | +40.9% | opportunistic | 100.0 | 100.0 |
| 2 | Liuzza Nicholas Reyland JR | officer | Beeline Holdings (BLNE) | 2025-06-13 | P | 6 | 74,910 | 1.01,3.02,9.01 | 1 | +40.9% | opportunistic | 100.0 | 100.0 |
| 3 | MARSHALL ALLAN | officer | Upexi (UPXI) | 2025-07-11 | P | 1 | 799,998 | 8.01,9.01 | 1 | +40.9% | opportunistic | 100.0 | 99.99 |
| 4 | Altman Peter | officer | BioCardia (BCDA) | 2025-09-19 | P | 1 | 60,000 | 8.01,9.01 | 1 | +20.7% | opportunistic | 100.0 | 99.97 |
| 5 | Altman Peter | officer | BioCardia (BCDA) | 2025-06-30 | P | 1 | 50,120 | 3.02,8.01,9.01 | 2 | +19.7% | opportunistic | 99.5 | 99.95 |
| 6 | Moran Kyle | officer | Wave Life Sciences (WVE) | 2025-12-08 | S | 6 | 4,104,229 | 1.01,7.01,8.01,9.01 | 3 | −21.6% | opportunistic | 99.0 | 99.42 |
| 7 | Strobo Robert | officer | Paysign (PAYS) | 2025-08-04 | S | 1 | 188,034 | 2.02,9.01 | 1 | −25.8% | opportunistic | 98.47 | 99.60 |
| 8 | EVANS GARY C | officer | US Antimony (UAMY) | 2024-12-10 | P | 1 | 290,000 | 5.02,7.01,8.01,9.01 | 1 | +32.2% | opportunistic | 97.71 | 99.98 |
| 9 | EVANS GARY C | officer | US Antimony (UAMY) | 2025-09-26 | P | 1 | 613,000 | 7.01,9.01 | 6 | +40.9% | opportunistic | 97.5 | 99.99 |
| 10 | Mastrangelo Joe | officer | Eos Energy (EOSE) | 2025-05-16 | S | 1 | 1,854,834 | 5.02,9.01 | 6 | −30.9% | opportunistic | 97.5 | 99.87 |
| 11 | Moss David J | officer | Inmune Bio (INMB) | 2024-04-19 | P | 1 | 149,993 | 1.01,8.01,9.01 | 1 | +38.5% | opportunistic | 95.18 | 99.98 |
| 12 | MIDDLETON FRED A | director | CalciMedica (CALC) | 2024-01-23 | P | 7 | 2,513,721 | 1.01,2.02,3.02,7.01,8.01,9.01 | 1 | +33.2% | opportunistic | 95.0 | 100.0 |
| 13 | Hayes Robert Michael | director | Sharps Technology (SKYA) | 2025-08-22 | P | 1 | 641,000 | 1.01,3.02,5.02,5.03,5.07,7.01,8.01,9.01 | 1 | +40.9% | opportunistic | 95.0 | 100.0 |
| 14 | Salkind Gene | director | Upexi (UPXI) | 2025-04-17 | P | 1 | 550,002 | 7.01,8.01,9.01 | 1 | +40.9% | opportunistic | 95.0 | 100.0 |
| 15 | Young Donald R | officer | Aspen Aerogels (ASPN) | 2024-05-28 | S | 3 | 12,704,618 | 7.01,9.01 | 11 | −17.9% | opportunistic | 95.0 | 99.35 |
| 16 | Williams Gregg | director | Vivani Medical (VANI) | 2025-09-15 | P | 2 | 2,400,001 | 8.01,9.01 | 2 | +21.3% | opportunistic | 94.5 | 100.0 |
| 17 | Francis Chris | officer | Wave Life Sciences (WVE) | 2025-12-08 | S | 9 | 6,428,126 | 1.01,7.01,8.01,9.01 | 3 | −21.6% | opportunistic | 93.43 | 98.93 |
| 18 | BOLNO PAUL | officer | Wave Life Sciences (WVE) | 2025-08-22 | S | 1 | 2,195,245 | 7.01,8.01,9.01 | 7 | −25.0% | opportunistic | 93.15 | 99.35 |
| 19 | BOLNO PAUL | officer | Wave Life Sciences (WVE) | 2025-03-07 | S | 1 | 1,617,569 | 7.01,8.01,9.01 | 13 | −17.9% | opportunistic | 93.13 | 98.90 |
| 20 | Parmer George | director | Amesite (AMST) | 2025-01-07 | P | 1 | 249,999 | 1.01,3.02,7.01,8.01,9.01 | 2 | +22.7% | opportunistic | 91.61 | 99.94 |

Grouping by filing turns the 4 Moran / WVE rows and 3 MIDDLETON / CALC rows of the trade-level list into one row each, which shows the full size: $4.1M across 6 lots and $2.5M across 7 lots.

## Findings

1. **`strong_alert` is a short, readable list:** 658 filings out of 256,426 (0.26%). The two scores now agree more (correlation 0.17, top-500 overlap 11.4%). All strong alerts are, by construction, rule ≥ 70, which effectively requires a direction-matched material 8-K plus a strong role, history or size profile.
2. **`ml_score` now surfaces size anomalies that `rule_score` underweights.** Large fund and 10% owner purchases (RA Capital $53.7M, Alrajhi $14.3M, Levinson $10M) have `rule_score` 55–89 because the role points for 10% owners are low. These could be a separate "large outside-holder" alert type.
3. **Clusters of insiders:** Wave Life Sciences has three officers (Moran, Francis, Bolno) in the top 20 strong alerts, selling before the same kind of 8-K. A per-issuer view (several insiders, same window) is a natural next step.
4. **Point-in-time median:** 63,541 trades (11%) have no earlier trade by the same insider and score as neutral size. They are mostly insiders' first trades in 2021, plus new insiders.
5. **Winsorizing caps `event_ar_5` at +40.9%,** so many top events look identical. The other parts decide their ranking.
6. **Limits unchanged:** prices only for companies Stooq covers, no beta adjustment (see `FUTURE_WORK.md`), and `label` = insufficient_history for every trade before 2024.
