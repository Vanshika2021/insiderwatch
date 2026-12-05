# Phase 4 run: alerts (trade → next 8-K, rule_score, ml_score)

Run on 2026-12-05 on YARN: `jobs/alerts.py` (4 executors × 4g, 2 cores), then `jobs/checks/alerts_summary.py`.

Output: `gold/alerts`, **563,787 rows** (48.0 MB), one per `trade_returns` trade (`price_outlier` and `value_outlier` already excluded). Every row has `rule_score` and `ml_score`. Columns and weights are in `SCHEMA.md`.

The cluster has no scikit-learn, pandas or pyarrow. They were installed with `pip --target` into `~/iw_pylibs` on the master and shipped to the executors as `~/iw_pylibs.zip` with `--archives`. An import check passed on all three worker hosts (sklearn 1.5.2, pandas 2.2.3, pyarrow 17.0.0).

## Steps 1–3: links and labels

| Metric | Trades |
|---|---:|
| Linked to an 8-K 1–30 trading days later | **369,038 (65.5%)** |
| Linked 8-K is material | 41,836 (7.4%) |
| `direction_match` | 160,836 (28.5%) |
| Material **and** direction match | **22,062 (3.9%)** |

| `label` | Trades |
|---|---:|
| insufficient_history | 480,818 (85.3%) |
| routine | 54,551 (9.7%) |
| opportunistic | 28,418 (5.0%) |

Most trades are `insufficient_history` because every trade from 2021–2023 is (the data starts in 2021), as are insiders who didn't trade in all three prior years.

## Step 4: winsorization (1st / 99th percentile)

| Column | Lower | Upper |
|---|---:|---:|
| `ar_5` | −19.57% | +25.07% |
| `ar_20` | −36.99% | +47.28% |
| `ar_60` | −55.22% | +85.55% |
| `event_ar_5` | −30.90% | +40.87% |

`event_ar_5` was winsorized over the linked trades. That's why +40.87% (the cap) shows up so often in the top lists below.

## Steps 5–6: score distributions

| Score | mean | sd | p1 | p5 | p25 | median | p75 | p95 | p99 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `rule_score` | 20.2 | 12.8 | 0 | 0 | 12.5 | 19.0 | 26.7 | 42.0 | 66.0 |
| `ml_anomaly` (raw) | 0.468 | 0.070 | 0.364 | 0.368 | 0.414 | 0.459 | 0.517 | 0.597 | 0.646 |
| `ml_score` (percentile) | 50.0 | 28.9 | 1 | 5 | 25 | 50 | 75 | 95 | 99 |

`rule_score` histogram:

| Bucket | Trades |
|---|---:|
| 0–9 | 93,492 |
| 10–19 | 207,183 |
| 20–29 | 173,177 |
| 30–39 | 57,557 |
| 40–49 | 12,242 |
| 50–59 | 8,571 |
| 60–69 | 8,952 |
| 70–79 | 2,283 |
| 80–89 | 298 |
| 90–99 | 28 |
| 100 | 4 |

Average contribution of each part to `rule_score`:

| Part | Mean | Notes |
|---|---:|---|
| `rs_role` | 12.4 | Most trades are by officers |
| `rs_proximity` | 5.9 | |
| `rs_size` | 2.4 | |
| `rs_event` | 1.9 | p99 = 40, so the large weight only applies to the ~4% matched material trades |
| `rs_history` | −0.2 | |
| `rs_10b5_1` | −2.4 | |

**Correlation between `rule_score` and `ml_score`: 0.11.** The two scores rank trades very differently.

## Top 20 by rule_score

Value is in USD. `ar_5` is the linked event's 5-day abnormal return (winsorized). Every row has `aff_10b5_1` = false.

| # | Owner | Role | Issuer (ticker) | Date | P/S | Value | Event items | Days | Event ar_5 | Label | Rule | ML |
|---:|---|---|---|---|---|---:|---|---:|---:|---|---:|---:|
| 1 | MARSHALL ALLAN | officer | UPEXI, INC. (UPXI) | 2025-04-17 | P | 1,500,001 | 7.01,8.01,9.01 | 1 | +40.9% | opportunistic | 100.0 | 99.99 |
| 2 | MARSHALL ALLAN | officer | UPEXI, INC. (UPXI) | 2025-07-11 | P | 799,998 | 8.01,9.01 | 1 | +40.9% | opportunistic | 100.0 | 99.98 |
| 3 | Liuzza Nicholas Reyland JR | officer | Beeline Holdings (BLNE) | 2025-06-13 | P | 71,588 | 1.01,3.02,9.01 | 1 | +40.9% | opportunistic | 100.0 | 99.99 |
| 4 | Altman Peter | officer | BioCardia (BCDA) | 2025-09-19 | P | 60,000 | 8.01,9.01 | 1 | +20.7% | opportunistic | 100.0 | 99.85 |
| 5 | Altman Peter | officer | BioCardia (BCDA) | 2025-06-30 | P | 50,120 | 3.02,8.01,9.01 | 2 | +19.7% | opportunistic | 99.5 | 99.84 |
| 6 | Mastrangelo Joe | officer | Eos Energy (EOSE) | 2025-05-16 | S | 1,854,834 | 5.02,9.01 | 6 | −30.9% | opportunistic | 97.5 | 99.65 |
| 7 | EVANS GARY C | officer | US Antimony (UAMY) | 2025-09-26 | P | 613,000 | 7.01,9.01 | 6 | +40.9% | opportunistic | 97.5 | 99.97 |
| 8 | EVANS GARY C | officer | US Antimony (UAMY) | 2024-12-10 | P | 290,000 | 5.02,7.01,8.01,9.01 | 1 | +32.2% | opportunistic | 97.1 | 99.95 |
| 9 | Strobo Robert | officer | Paysign (PAYS) | 2025-08-04 | S | 188,034 | 2.02,9.01 | 1 | −25.8% | opportunistic | 95.1 | 98.93 |
| 10 | Young Donald R | officer | Aspen Aerogels (ASPN) | 2024-05-29 | S | 5,192,797 | 7.01,9.01 | 11 | −17.9% | opportunistic | 95.0 | 98.47 |
| 11 | MIDDLETON FRED A | director | CalciMedica (CALC) | 2024-01-23 | P | 900,417 | 1.01,2.02,3.02,7.01,8.01,9.01 | 1 | +33.2% | opportunistic | 95.0 | 100.0 |
| 12 | MIDDLETON FRED A | director | CalciMedica (CALC) | 2024-01-23 | P | 719,546 | (same 8-K) | 1 | +33.2% | opportunistic | 95.0 | 99.99 |
| 13 | Hayes Robert Michael | director | Sharps Technology (SKYA) | 2025-08-22 | P | 641,000 | 1.01,3.02,5.02,5.03,5.07,7.01,8.01,9.01 | 1 | +40.9% | opportunistic | 95.0 | 100.0 |
| 14 | MIDDLETON FRED A | director | CalciMedica (CALC) | 2024-01-23 | P | 535,301 | (same 8-K) | 1 | +33.2% | opportunistic | 95.0 | 99.99 |
| 15 | Moran Kyle | officer | Wave Life Sciences (WVE) | 2025-12-09 | S | 1,001,500 | 1.01,7.01,8.01,9.01 | 2 | −21.6% | opportunistic | 94.6 | 98.34 |
| 16 | Young Donald R | officer | Aspen Aerogels (ASPN) | 2024-05-28 | S | 6,730,600 | 7.01,9.01 | 12 | −17.9% | opportunistic | 94.5 | 98.66 |
| 17 | Williams Gregg | director | Vivani Medical (VANI) | 2025-09-15 | P | 1,650,001 | 8.01,9.01 | 2 | +21.3% | opportunistic | 94.5 | 99.95 |
| 18 | Williams Gregg | director | Vivani Medical (VANI) | 2025-09-15 | P | 750,000 | 8.01,9.01 | 2 | +21.3% | opportunistic | 94.5 | 99.93 |
| 19 | Moran Kyle | officer | Wave Life Sciences (WVE) | 2025-12-08 | S | 900,000 | 1.01,7.01,8.01,9.01 | 3 | −21.6% | opportunistic | 93.5 | 98.19 |
| 20 | BOLNO PAUL | officer | Wave Life Sciences (WVE) | 2025-08-22 | S | 2,195,245 | 7.01,8.01,9.01 | 7 | −25.0% | opportunistic | 93.2 | 98.99 |

All 20 are opportunistic, direction-matched material events in 2024–2025. 2024 is the first year an insider can be labeled opportunistic, which is why all 20 are from 2024–2025.

## Top 20 by ml_score

`ml_score` is rounded to 2 decimals, so many trades tie at 100.0. Ties are listed by value, descending. Event 3.02 = unregistered equity sale.

| # | Owner | Role | Issuer (ticker) | Date | P/S | Value | Event items | Days | Event ar_5 | Label | 10b5-1 | Rule | ML |
|---:|---|---|---|---|---|---:|---|---:|---:|---|---|---:|---:|
| 1 | RA Capital Healthcare Fund LP | director | Janux Therapeutics (JANX) | 2024-10-18 | P | 53,700,000 | 7.01,8.01,9.01 | 30 | +36.0% | routine | no | 55.5 | 100.0 |
| 2 | Levinson Sam | 10% owner | Sonida Senior Living (SNDA) | 2024-02-01 | P | 10,000,004 | 1.01,3.02,8.01,9.01 | 3 | +28.8% | opportunistic | no | 89.0 | 100.0 |
| 3 | BAKER JULIAN | 10% owner | Celcuity (CELC) | 2025-09-08 | P | 8,518,679 | 7.01,8.01,9.01 | 30 | +40.9% | opportunistic | no | 75.5 | 100.0 |
| 4 | Topline Capital Partners, LP | 10% owner | NerdWallet (NRDS) | 2024-10-22 | P | 4,676,824 | 2.02,7.01,9.01 | 5 | +36.3% | opportunistic | no | 88.0 | 100.0 |
| 5 | MIDDLETON FRED A | director | CalciMedica (CALC) | 2024-01-23 | P | 900,417 | 1.01,2.02,3.02,7.01,8.01,9.01 | 1 | +33.2% | opportunistic | no | 95.0 | 100.0 |
| 6 | Hayes Robert Michael | director | Sharps Technology (SKYA) | 2025-08-22 | P | 641,000 | 1.01,3.02,5.02,5.03,5.07,7.01,8.01,9.01 | 1 | +40.9% | opportunistic | no | 95.0 | 100.0 |
| 7 | BAKER JULIAN | 10% owner | Celcuity (CELC) | 2025-09-08 | P | 22,512 | 7.01,8.01,9.01 | 30 | +40.9% | opportunistic | no | 60.5 | 100.0 |
| 8 | Topline Capital Partners, LP | 10% owner | Paysign (PAYS) | 2024-03-18 | P | 22,233 | 2.02,9.01 | 6 | +34.7% | opportunistic | no | 72.5 | 100.0 |
| 9 | Control Empresarial de Capitales | 10% owner | ProKidney (PROK) | 2025-04-17 | P | 18,750 | 5.07,7.01 | 29 | +34.1% | opportunistic | no | 61.0 | 100.0 |
| 10 | Dougan Brady W | director | Humacyte (HUMA) | 2024-11-19 | P | 7,979 | 7.01,8.01,9.01 | 22 | +40.9% | opportunistic | no | 69.5 | 100.0 |
| 11 | Turtle Creek Asset Management | 10% owner | JELD-WEN (JELD) | 2025-04-23 | P | 362 | 2.02,7.01,9.01 | 8 | −27.3% | opportunistic | no | 41.5 | 100.0 |
| 12 | BROADWOOD PARTNERS, L.P. | 10% owner | STAAR Surgical (STAA) | 2024-05-09 | P | 43 | 5.02,5.07,9.01 | 29 | +18.9% | routine | no | 36.0 | 100.0 |
| 13 | Young Caroline | director | Cumberland Pharma (CPIX) | 2024-10-31 | P | 37 | 8.01 | 26 | +40.9% | insufficient_history | yes | 37.5 | 100.0 |
| 14 | Abdiel Capital LP | 10% owner | Appian (APPN) | 2024-07-30 | P | 36 | 8.01,9.01 | 1 | −22.7% | routine | no | 20.0 | 100.0 |
| 15 | Young Caroline | director | Cumberland Pharma (CPIX) | 2024-12-18 | P | 22 | 8.01 | 30 | +40.9% | insufficient_history | yes | 35.5 | 100.0 |
| 16 | Young Caroline | director | Cumberland Pharma (CPIX) | 2024-11-29 | P | 21 | 8.01 | 6 | +40.9% | insufficient_history | yes | 47.5 | 100.0 |
| 17 | Young Caroline | director | Cumberland Pharma (CPIX) | 2024-12-02 | P | 20 | 8.01 | 5 | +40.9% | insufficient_history | yes | 48.0 | 100.0 |
| 18 | Young Caroline | director | Cumberland Pharma (CPIX) | 2024-12-03 | P | 19 | 8.01 | 4 | +40.9% | insufficient_history | yes | 48.5 | 100.0 |
| 19 | Young Caroline | director | Cumberland Pharma (CPIX) | 2024-11-27 | P | 18 | 8.01 | 7 | +40.9% | insufficient_history | yes | 47.0 | 100.0 |
| 20 | Young Caroline | director | Cumberland Pharma (CPIX) | 2024-12-04 | P | 18 | 8.01 | 3 | +40.9% | insufficient_history | yes | 49.0 | 100.0 |

## Overlap and matched material events

| | rule_score | ml_score |
|---|---:|---:|
| Top 20 that are direction-matched material events | **20 (100%)** | 18 (90%) |
| Top 500 that are direction-matched material events | **500 (100%)** | 371 (74.2%) |
| Top 500 purchases (P) | 131 | 424 |
| Top 500 opportunistic | 222 | 247 |

**Overlap of the two top-500 lists: 41 trades (8.2%).**

## Findings

1. **`rule_score` is driven by the event.** The 40-point material-and-direction-match part decides the top: all 500 of its top trades are direction-matched material events. Below that, role (mean 12.4 points) and proximity (5.9) carry most of the score. Since only 3.9% of trades get the 40 points, most trades sit at 10–30.
2. **`ml_score` finds rare combinations, not the "most suspicious" ones.** Its top list mixes very large purchases by 10% owners and funds (RA Capital, $53.7M) with tiny trades ($18–$362). Tiny trades are far below the insider's usual size, and the Isolation Forest flags both tails of `log_value_vs_median`, so a $20 buy is as "unusual" as a $50M one. It also strongly favours purchases (424 of its top 500 vs 131 for `rule_score`), because purchases are rare (about 15% of trades).
3. **The two scores disagree** (correlation 0.11, 8.2% top-500 overlap). They are not interchangeable. A combined list (e.g. a high `rule_score` and `ml_score` ≥ 95) or a one-sided size feature (only above-median size counts) would make `ml_score` more useful as an alert.
4. **One filing can fill several top slots.** A single Form 4 often reports several lots, each a separate trade row. For example, MIDDLETON / CalciMedica on 2024-01-23 has 3 rows, and Young Caroline / CPIX has 7 tiny daily buys. Grouping alerts by (owner, issuer, filing) would make the list easier to read.
5. **Possible look-ahead (lack of point-in-time data):** `insider_median_value` uses all of an insider's 2021–2025 trades, including later ones. For a real-time alert, the median should only use trades before `trans_date`.
6. **Winsorizing caps `event_ar_5` at +40.87%,** so many top events look identical. Ranking among them is decided by the other parts.
