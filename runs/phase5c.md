# Phase 5c: placebo test, do insiders time trades before news better than chance?

Run on 2026-12-07 on YARN with `jobs/analysis/placebo.py` (`IW_RUN=full`). There were two runs:
- **Per trade (as specified):** each trade gets its own random placebo day. 309 s.
- **Clustered (robustness):** all trades of one issuer, day and direction share a placebo day. 332 s.

Both use 100 seeds. Each run joins about 120M placebo trades to a 10.3M-row table of (issuer, day) 8-K links, then aggregates per seed and breakdown cell on the executors.

## Method

**Sample**
- `full/gold/alerts`, 2015–2025, with `price_outlier` and `value_outlier` excluded.
- **1,206,113 trades** with a valid trading-day index.
- The label is `label_p` for purchases and `label_s` for sales, from `routine_ps`; missing → `insufficient_history`.

**Real**
- Each trade links, as in Phase 4, to its issuer's 8-K or 8-K/A filed 1–30 trading days after day 0: the nearest *material* one if any, else the nearest. Material means |ar_5| ≥ 16.58%, Phase 3's top 10%.
- **(a) Hit rate:** the share of trades whose linked 8-K is material.
- **(b) Direction match:** among the hits, the share where (P and ar_5 > 0) or (S and ar_5 < 0).
- **(c) Signed event return:** among the hits, the mean of ar_5 for P and −ar_5 for S, so positive means the insider was on the right side. ar_5 is winsorized to [-33.3%, +39.5%].

**Placebo** (seeds 0–99)
- Each trade moves to a uniformly random trading day whose date is within ±365 calendar days of the real date, excluding the real day 0 ± 30 trading days. The issuer and P/S stay the same.
- (a)–(c) are recomputed with exactly the same linking rule.
- The draw is `xxhash64(id, seed) mod (number of candidate days)`, so every run is reproducible.

**Why the clustered placebo is the primary comparison.** One Form 4 often reports several lots, and several insiders of one company often trade on the same day. Those trades share one real outcome. The per-trade placebo scatters them across different random days, which makes the placebo distribution far too narrow, so its z-scores (≈ ±50) are overstated about fourfold. The clustered placebo moves all trades of one (issuer, trans_date, P/S) together (537,659 clusters). Its spread is the honest one. Both placebos have the same mean.

**Checks**
- 0 placebo days violate the window, i.e. fall inside the excluded ±30 days or outside ±365 days (checked on 5 seeds).
- **Lifespan bias:** 3.7% of placebo days fall outside the issuer's 8-K filing span (before its first 8-K − 30 days, or after its last), vs 2.0% of real days. This slightly *lowers* the placebo hit rate. It can't explain why the real hit rate is lower, and it doesn't affect (b) or (c), which only use trades followed by a material 8-K.
- The unit tests of the placebo-day mapping (valid and distinct candidates, including at the calendar edges) and of the metric arithmetic pass.

## Overall result

| Metric | Real | Placebo mean | Placebo 2.5–97.5% (clustered) | Real − placebo | z (clustered) | z (per trade) | p (clustered) |
|---|---:|---:|---|---:|---:|---:|---:|
| (a) Hit rate | 5.38% | 6.71% | [6.60%, 6.81%] | **-1.33 pp** | **-23.4** | -68.0 | 1.00 |
| (b) Direction match | 51.69% | 44.17% | [43.14%, 45.42%] | **+7.52 pp** | **+12.6** | +50.4 | < 0.01 |
| (c) Signed event ar_5 | 0.06% | -3.63% | [-4.10%, -2.96%] | **+3.69 pp** | **+12.9** | +50.6 | < 0.01 |

p is the share of placebo runs at or above the real value. "< 0.01" means the real value beats all 100 runs; p = 1.00 means it's below all 100.

![Placebo direction-match rates vs real](phase5c_chart.png)

## Breakdowns (real vs clustered placebo)

### Buy vs sell

| Group | Trades | Hits | Hit rate real / placebo | Direction match real / placebo [2.5–97.5%] | Δ match | z (clustered) | p | Signed ar_5 real / placebo | z (per trade) |
|---|---:|---:|---|---|---:|---:|---:|---|---:|
| P | 313,668 | 13,837 | 4.41% / 4.92% | 62.38% / 53.75% [51.92%, 55.63%] | +8.64 pp | +8.8 | < 0.01 | 7.23% / 3.32% | +24.1 |
| S | 892,445 | 51,012 | 5.72% / 7.34% | 48.79% / 41.92% [40.71%, 43.26%] | +6.87 pp | +10.0 | < 0.01 | -1.88% / -5.26% | +42.1 |

### Role

| Group | Trades | Hits | Hit rate real / placebo | Direction match real / placebo [2.5–97.5%] | Δ match | z (clustered) | p | Signed ar_5 real / placebo | z (per trade) |
|---|---:|---:|---|---|---:|---:|---:|---|---:|
| 10% owner | 132,894 | 8,821 | 6.64% / 7.19% | 61.88% / 48.75% [45.88%, 51.25%] | +13.12 pp | +8.6 | < 0.01 | 5.00% / -1.81% | +27.9 |
| director | 309,543 | 13,921 | 4.50% / 6.53% | 50.70% / 45.18% [43.32%, 47.22%] | +5.52 pp | +5.5 | < 0.01 | 0.49% / -2.90% | +16.8 |
| officer | 722,547 | 40,740 | 5.64% / 6.97% | 49.10% / 42.91% [41.74%, 44.48%] | +6.19 pp | +9.1 | < 0.01 | -1.39% / -4.28% | +34.6 |
| other | 41,129 | 1,367 | 3.32% / 1.96% | 73.15% / 43.48% [26.25%, 62.47%] | +29.68 pp | +3.2 | < 0.01 | 7.19% / -3.23% | +19.8 |

### Label (label_p / label_s)

| Group | Trades | Hits | Hit rate real / placebo | Direction match real / placebo [2.5–97.5%] | Δ match | z (clustered) | p | Signed ar_5 real / placebo | z (per trade) |
|---|---:|---:|---|---|---:|---:|---:|---|---:|
| insufficient_history | 914,196 | 50,010 | 5.47% / 6.72% | 51.04% / 44.61% [43.44%, 46.16%] | +6.42 pp | +9.3 | < 0.01 | -0.41% / -3.51% | +35.3 |
| opportunistic | 113,006 | 5,307 | 4.70% / 6.71% | 55.04% / 43.75% [40.50%, 47.35%] | +11.30 pp | +6.2 | < 0.01 | 1.97% / -3.36% | +19.0 |
| routine | 178,911 | 9,532 | 5.33% / 6.68% | 53.24% / 42.17% [39.92%, 44.49%] | +11.07 pp | +9.5 | < 0.01 | 1.49% / -4.41% | +25.8 |

### 10b5-1 plan

| Group | Trades | Hits | Hit rate real / placebo | Direction match real / placebo [2.5–97.5%] | Δ match | z (clustered) | p | Signed ar_5 real / placebo | z (per trade) |
|---|---:|---:|---|---|---:|---:|---:|---|---:|
| false | 192,103 | 16,128 | 8.40% / 11.08% | 44.37% / 42.98% [41.39%, 45.09%] | +1.39 pp | +1.4 | 0.10 | -3.80% / -4.06% | +4.5 |
| true | 91,853 | 8,211 | 8.94% / 10.71% | 49.43% / 38.24% [35.98%, 40.53%] | +11.19 pp | +8.0 | < 0.01 | -1.03% / -6.96% | +23.4 |
| unknown (pre-2023) | 922,157 | 40,510 | 4.39% / 5.40% | 55.06% / 45.85% [44.48%, 47.42%] | +9.20 pp | +11.6 | < 0.01 | 1.82% / -2.78% | +38.9 |

### Days from trade to the material 8-K

| Group | Trades | Hits | Hit rate real / placebo | Direction match real / placebo [2.5–97.5%] | Δ match | z (clustered) | p | Signed ar_5 real / placebo | z (per trade) |
|---|---:|---:|---|---|---:|---:|---:|---|---:|
| 1-5 | 1,206,113 | 12,041 | 1.00% / 1.26% | 51.32% / 45.00% [42.85%, 47.22%] | +6.31 pp | +5.3 | < 0.01 | -0.14% / -3.32% | +15.7 |
| 6-30 | 1,206,113 | 52,808 | 4.38% / 5.45% | 51.77% / 43.98% [42.95%, 45.06%] | +7.79 pp | +12.9 | < 0.01 | 0.11% / -3.70% | +50.2 |

For this breakdown, **trades** is all trades, and the hit rate is the share of all trades followed by a material 8-K *of that kind* (or within that many days).

### Event type of the material 8-K

| Group | Trades | Hits | Hit rate real / placebo | Direction match real / placebo [2.5–97.5%] | Δ match | z (clustered) | p | Signed ar_5 real / placebo | z (per trade) |
|---|---:|---:|---|---|---:|---:|---:|---|---:|
| 1.01 agreement | 1,206,113 | 6,497 | 0.54% / 0.61% | 43.59% / 39.52% [36.31%, 43.33%] | +4.06 pp | +2.1 | 0.01 | -3.77% / -5.96% | +7.8 |
| 2.02 earnings | 1,206,113 | 32,994 | 2.74% / 4.06% | 52.79% / 43.68% [42.34%, 45.29%] | +9.10 pp | +12.1 | < 0.01 | 0.72% / -3.91% | +41.1 |
| 5.02 exec change | 1,206,113 | 5,995 | 0.50% / 0.49% | 56.36% / 45.85% [42.72%, 48.96%] | +10.52 pp | +6.2 | < 0.01 | 2.87% / -2.40% | +17.1 |
| other | 1,206,113 | 19,363 | 1.61% / 1.55% | 51.09% / 46.75% [44.48%, 48.79%] | +4.34 pp | +4.1 | < 0.01 | -0.64% / -2.36% | +12.9 |

For this breakdown, **trades** is all trades, and the hit rate is the share of all trades followed by a material 8-K *of that kind* (or within that many days).

![Direction match by breakdown](phase5c_breakdown.png)

## Conclusion (plain English)

**Insiders do beat chance, but not in the way "trading ahead of news" suggests.**

**1. They trade *less* often right before big news than random timing would.**
- Only 5.4% of real trades are followed within 30 trading days by a material 8-K, vs 6.7% for random dates. Real is below all 100 placebo runs (clustered z = −23).
- The gap is largest for **earnings 8-Ks** (2.7% real vs 4.1% placebo). For executive-change and "other" 8-Ks there is no gap.
- This is what company **blackout windows** produce: insiders may not trade in the weeks before earnings, so their trades bunch up just *after* results.

**2. When big news does follow a trade, insiders are on the right side more often than chance.**
- Real trades match the direction of the material 8-K's move **51.7%** of the time, vs **44.2%** for random dates: **+7.5 percentage points**, clustered z = +12.6, beating all 100 runs.
- The signed event return improves by **+3.7 pp**, from −3.6% under random timing to +0.1%.
- The placebo baseline is below 50% because most hits are sales (79%, 51,012 of 64,849), and material 8-K moves after random dates are up slightly more often than down. Random-date purchases match 53.8% of the time and random-date sales only 41.9%. So a randomly timed sale is "wrong" more often than right. The +7.5 pp is measured against that baseline, not against 50%.

**3. Where the edge is (direction match, real − placebo)**
- **Purchases:** +8.6 pp (62.4% vs 53.8%). **Sales:** +6.9 pp. Purchases are on the right side of the news more often in absolute terms.
- **By role:** **10% owners +13.1 pp**, the strongest of the large groups. Officers +6.2, directors +5.5.
- **By label:** opportunistic +11.3 pp and **routine +11.1 pp**, almost the same. This matches Phases 5a and 5b: the label doesn't separate informed from uninformed trades.
- **By timing:** 1–5 days before the 8-K +6.3 pp, 6–30 days +7.8 pp. The edge isn't concentrated in the last few days.
- **By event:** **executive changes (5.02) +10.5 pp**, **earnings (2.02) +9.1 pp**, other +4.3, agreements (1.01) +4.1 (only marginal, p = 0.01).
- **By 10b5-1 plan:** a surprise.
  - **Trades marked as 10b5-1 plan trades** (2023 onwards) show **+11.2 pp**.
  - **Non-plan trades from the same period** show only +1.4 pp, not significant (p = 0.10).
  - Plan trades are supposed to be scheduled in advance and uninformed. Possible explanations include *when* plans are adopted or changed (the reason the SEC added a cooling-off period in 2023) and plan sales being timed around predictable events. This is worth its own follow-up rather than a conclusion here.

**4. How big is the effect?**
- Material 8-Ks follow only about 5% of trades. So the timing edge applies to roughly 65k of 1.2M trades, and moves their direction match from about 44% to about 52%.
- That's a real, measurable signal in aggregate, but weak for any single trade. It supports using a **direction-matched material 8-K** as an alert ingredient, as Phase 4's `rule_score` does, rather than alerting on trades alone.

**Caveats**
1. **Not proof of trading on private information.** The test shows insiders' trades line up with subsequent news better than random dates do. Some of that could be contrarian or momentum timing, such as selling after run-ups that later reverse, rather than knowledge of the specific 8-K. The placebo keeps the issuer and direction fixed but not the stock's recent price path.
2. **Weighting by trade:** all metrics weight by trade (lot), so insiders and issuers with many lots count more. The clustered placebo corrects the *uncertainty* for this, but not the weighting.
3. **Placebo dates near the edges:** placebo dates for 2015 and 2025 trades can only reach about 1 year into data that exists on one side. The ±365-day window is clipped to the 2015–2025 calendar, as specified.
