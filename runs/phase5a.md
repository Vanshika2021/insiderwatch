# Phase 5a: replication test (opportunistic vs routine insiders)

Run on 2026-12-06 with `jobs/analysis/replication.py` on YARN (`IW_RUN=full`, 170 s). Spark filters `shared/full/gold/alerts`, and the driver computes the statistics with numpy and scipy. Random seed 42, 1,000 bootstrap draws. The raw results are in `results.json`, which is not committed and can be regenerated with the command in the script's docstring.

## Question

Are trades by **opportunistic** insiders followed by different abnormal returns than trades by **routine** insiders? The classic finding (Cohen, Malloy & Pomorski, 2012) is that opportunistic trades carry information about future returns and routine ones don't. If that holds here, we'd expect:
- **Purchases:** opportunistic − routine > 0
- **Sales:** opportunistic − routine < 0

## Sample and method

- **Trades:** `shared/full/gold/alerts`, `trans_date` in 2018–2025, `label` in {routine, opportunistic}, price and value outliers excluded. That gives **324,179 trades by 13,009 insiders**.
- **Labels:** from the MapReduce job with `MIN_YEAR` = 2015. An insider is labeled for year Y only if they traded in each of Y−1, Y−2 and Y−3. They are `routine` if some calendar month is common to all three years, otherwise `opportunistic`.
- **Returns:** `ar_20` and `ar_60` are abnormal returns versus SPY over the 20 and 60 trading days after the trade-day close, winsorized at the 1st/99th percentile (Phase 4). Trades without a return at a horizon are dropped for that horizon only.
- **Statistics:** n (with the number of distinct insiders), mean and median per group.
- **Δ (difference) = opportunistic − routine,** for the mean and the median. The **95% CI comes from a bootstrap that resamples insiders**: each draw picks insiders with replacement and keeps all of their trades. One insider can have hundreds of trades, and those aren't independent, so resampling trades individually would make the CIs far too narrow.
- **Mann-Whitney U p-value:** two-sided, trade-level. It treats every trade as independent, so it **overstates significance**. It's reported because it was requested; the bootstrap CI is the result to rely on.

![Median 60-day abnormal return by label and trade type, with 95% bootstrap CIs](phase5a_chart.png)

## Results

Δ values are differences in percentage points between the two groups' means or medians.

### Main: 2018–2025

| P/S | Horizon | n routine (insiders) | n opp. (insiders) | mean routine | mean opp. | Δ mean [95% CI] | median routine | median opp. | Δ median [95% CI] | MWU p |
|---|---|---|---|---|---|---|---|---|---|---|
| P | +20d | 29,512 (1,104) | 17,032 (2,202) | +1.32% | +1.13% | −0.19% [−1.71%, +1.16%] | −0.17% | +0.37% | +0.54% [−0.40%, +1.31%] | 0.011 |
| P | +60d | 28,892 (1,090) | 16,666 (2,174) | +1.58% | +1.46% | −0.12% [−3.55%, +2.80%] | −1.41% | −1.42% | −0.01% [−2.68%, +1.73%] | 0.319 |
| S | +20d | 132,298 (4,131) | 87,982 (6,714) | −0.40% | −0.43% | −0.03% [−0.60%, +0.50%] | −0.62% | −0.58% | +0.04% [−0.42%, +0.46%] | 0.430 |
| S | +60d | 128,403 (4,121) | 86,449 (6,682) | −1.33% | −0.87% | +0.46% [−0.57%, +1.50%] | −2.06% | −1.97% | +0.09% [−0.94%, +1.17%] | 6.8e-06 |

### By year

| Year | P/S | Horizon | n routine (insiders) | n opp. (insiders) | mean routine | mean opp. | Δ mean [95% CI] | median routine | median opp. | Δ median [95% CI] | MWU p |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 2018 | P | +20d | 2,568 (310) | 1,293 (368) | +0.27% | +2.28% | +2.01% [+0.08%, +3.65%] | −0.69% | +1.89% | +2.59% [+0.67%, +3.85%] | 2.1e-10 |
| 2018 | P | +60d | 2,574 (310) | 1,285 (367) | +4.15% | +1.79% | −2.35% [−6.07%, +2.46%] | +1.97% | +1.25% | −0.72% [−4.55%, +1.79%] | 0.028 |
| 2018 | S | +20d | 11,648 (962) | 8,833 (1,796) | +1.01% | +0.34% | −0.67% [−1.43%, +0.08%] | +1.16% | +0.19% | −0.97% [−1.88%, +0.02%] | 1.4e-12 |
| 2018 | S | +60d | 11,646 (962) | 8,833 (1,795) | +2.77% | −0.14% | −2.91% [−4.48%, −1.27%] | +1.55% | −0.17% | −1.72% [−4.02%, +0.20%] | 2.2e-45 |
| 2019 | P | +20d | 2,503 (247) | 1,359 (409) | +2.68% | +1.19% | −1.49% [−8.38%, +3.26%] | −0.09% | +0.02% | +0.11% [−2.44%, +1.88%] | 0.703 |
| 2019 | P | +60d | 2,498 (247) | 1,358 (407) | −1.10% | +0.15% | +1.25% [−5.77%, +6.94%] | −2.16% | −2.12% | +0.04% [−3.64%, +2.83%] | 0.216 |
| 2019 | S | +20d | 12,685 (987) | 9,645 (1,800) | −0.17% | −1.35% | −1.18% [−1.84%, −0.45%] | −0.32% | −1.39% | −1.07% [−1.90%, −0.32%] | 3.1e-39 |
| 2019 | S | +60d | 12,691 (990) | 9,644 (1,799) | −0.56% | −1.31% | −0.74% [−2.91%, +1.56%] | −0.70% | −1.53% | −0.83% [−3.31%, +2.25%] | 6.0e-07 |
| 2020 | P | +20d | 3,225 (290) | 2,243 (573) | +3.60% | +0.42% | −3.18% [−7.15%, +0.42%] | +0.66% | −0.65% | −1.32% [−4.21%, +0.67%] | 3.0e-10 |
| 2020 | P | +60d | 3,217 (290) | 2,241 (574) | +8.62% | +5.24% | −3.38% [−12.41%, +5.10%] | +0.56% | +0.05% | −0.50% [−6.28%, +3.97%] | 6.3e-04 |
| 2020 | S | +20d | 17,807 (1,125) | 11,599 (1,674) | +1.74% | +1.38% | −0.37% [−2.06%, +1.49%] | +0.60% | +1.10% | +0.51% [−1.51%, +2.81%] | 0.549 |
| 2020 | S | +60d | 17,805 (1,125) | 11,599 (1,674) | +5.17% | +5.42% | +0.25% [−2.64%, +3.02%] | +2.37% | +2.30% | −0.07% [−3.22%, +3.00%] | 0.325 |
| 2021 | P | +20d | 2,061 (263) | 2,896 (422) | +0.30% | +1.19% | +0.89% [−0.43%, +2.31%] | −0.68% | +0.54% | +1.22% [−0.40%, +2.40%] | 3.9e-04 |
| 2021 | P | +60d | 2,063 (263) | 2,893 (422) | −1.43% | −3.20% | −1.77% [−7.38%, +3.48%] | −2.25% | −5.16% | −2.91% [−7.84%, +2.23%] | 3.1e-07 |
| 2021 | S | +20d | 21,535 (1,130) | 20,733 (1,922) | −2.08% | −1.28% | +0.80% [−0.64%, +2.17%] | −1.70% | −0.74% | +0.96% [−0.58%, +2.18%] | 9.7e-22 |
| 2021 | S | +60d | 21,535 (1,130) | 20,728 (1,922) | −6.38% | −3.57% | +2.81% [−0.72%, +6.15%] | −6.48% | −3.76% | +2.72% [−0.22%, +5.68%] | 8.6e-69 |
| 2022 | P | +20d | 5,405 (293) | 2,948 (508) | +2.31% | +1.82% | −0.49% [−3.41%, +3.08%] | +1.48% | +2.03% | +0.55% [−1.98%, +2.95%] | 0.813 |
| 2022 | P | +60d | 5,403 (293) | 2,940 (507) | +4.14% | +2.71% | −1.43% [−9.21%, +7.94%] | +1.72% | +1.58% | −0.14% [−11.18%, +6.30%] | 0.379 |
| 2022 | S | +20d | 14,986 (1,131) | 7,509 (1,525) | −1.31% | −1.26% | +0.05% [−1.45%, +1.37%] | −1.03% | −0.53% | +0.50% [−0.45%, +1.51%] | 4.9e-04 |
| 2022 | S | +60d | 14,985 (1,130) | 7,513 (1,525) | −2.89% | −1.40% | +1.49% [−0.49%, +3.54%] | −2.84% | −1.91% | +0.92% [−1.39%, +3.85%] | 3.1e-11 |
| 2023 | P | +20d | 5,040 (296) | 2,308 (512) | +0.08% | +2.59% | +2.51% [−0.44%, +5.27%] | −1.19% | +0.57% | +1.76% [−0.20%, +4.07%] | 1.5e-15 |
| 2023 | P | +60d | 5,046 (297) | 2,308 (514) | −3.87% | +2.72% | +6.60% [+1.39%, +11.34%] | −5.60% | −3.14% | +2.46% [−0.68%, +5.42%] | 7.1e-23 |
| 2023 | S | +20d | 14,432 (1,132) | 7,922 (1,550) | −0.25% | −1.89% | −1.64% [−2.65%, −0.63%] | +0.14% | −1.92% | −2.06% [−3.23%, −0.87%] | 8.9e-69 |
| 2023 | S | +60d | 14,433 (1,132) | 7,917 (1,547) | −1.50% | −4.93% | −3.43% [−5.90%, −0.87%] | −0.43% | −5.85% | −5.42% [−7.73%, −2.23%] | 1.3e-65 |
| 2024 | P | +20d | 4,958 (277) | 1,720 (435) | +2.41% | +0.15% | −2.26% [−4.88%, +0.64%] | +0.84% | −0.83% | −1.67% [−3.79%, +1.12%] | 1.8e-16 |
| 2024 | P | +60d | 4,949 (276) | 1,722 (435) | +7.07% | +1.10% | −5.97% [−12.75%, +2.98%] | +4.83% | −1.52% | −6.35% [−14.50%, +2.32%] | 1.7e-37 |
| 2024 | S | +20d | 17,656 (1,283) | 12,449 (1,684) | −1.23% | −0.41% | +0.82% [−0.35%, +1.90%] | −1.49% | −0.97% | +0.52% [−0.44%, +1.63%] | 6.2e-07 |
| 2024 | S | +60d | 17,656 (1,283) | 12,450 (1,686) | −1.81% | −0.03% | +1.78% [−1.04%, +4.55%] | −2.41% | −1.85% | +0.56% [−2.76%, +3.99%] | 5.6e-05 |
| 2025 | P | +20d | 3,752 (233) | 2,265 (459) | −1.45% | −0.55% | +0.90% [−4.42%, +5.63%] | −1.91% | −0.60% | +1.30% [−2.07%, +3.85%] | 4.5e-06 |
| 2025 | P | +60d | 3,142 (210) | 1,919 (408) | −7.89% | +1.69% | +9.58% [−0.32%, +18.20%] | −7.41% | −1.25% | +6.16% [−0.99%, +17.15%] | 1.0e-44 |
| 2025 | S | +20d | 21,549 (1,390) | 9,292 (1,517) | −0.20% | +1.28% | +1.49% [−0.91%, +4.22%] | −1.31% | +0.01% | +1.33% [−0.28%, +2.58%] | 2.0e-17 |
| 2025 | S | +60d | 17,652 (1,354) | 7,765 (1,423) | −3.01% | −0.03% | +2.97% [−1.12%, +6.70%] | −6.74% | −2.10% | +4.64% [+0.15%, +8.06%] | 2.1e-51 |

### Robustness (a): excluding aff_10b5_1 = true

| P/S | Horizon | n routine (insiders) | n opp. (insiders) | mean routine | mean opp. | Δ mean [95% CI] | median routine | median opp. | Δ median [95% CI] | MWU p |
|---|---|---|---|---|---|---|---|---|---|---|
| P | +20d | 27,590 (1,100) | 16,853 (2,199) | +1.17% | +1.14% | −0.04% [−1.60%, +1.34%] | −0.28% | +0.37% | +0.65% [−0.22%, +1.39%] | 3.2e-04 |
| P | +60d | 26,973 (1,086) | 16,487 (2,171) | +1.37% | +1.46% | +0.09% [−2.87%, +2.90%] | −1.49% | −1.40% | +0.09% [−1.97%, +1.96%] | 0.975 |
| S | +20d | 106,572 (3,920) | 77,057 (6,460) | −0.48% | −0.51% | −0.03% [−0.67%, +0.62%] | −0.57% | −0.62% | −0.05% [−0.58%, +0.47%] | 0.147 |
| S | +60d | 104,516 (3,907) | 76,173 (6,427) | −1.55% | −1.18% | +0.37% [−0.92%, +1.77%] | −2.14% | −2.14% | +0.00% [−1.21%, +1.34%] | 9.9e-04 |

### Robustness (b): officers and directors only

| P/S | Horizon | n routine (insiders) | n opp. (insiders) | mean routine | mean opp. | Δ mean [95% CI] | median routine | median opp. | Δ median [95% CI] | MWU p |
|---|---|---|---|---|---|---|---|---|---|---|
| P | +20d | 23,680 (1,010) | 12,713 (2,050) | +1.28% | +0.96% | −0.32% [−2.18%, +1.18%] | −0.23% | +0.19% | +0.42% [−0.77%, +1.32%] | 0.217 |
| P | +60d | 23,200 (996) | 12,395 (2,022) | +1.57% | +1.70% | +0.13% [−2.82%, +2.78%] | −1.37% | −1.33% | +0.05% [−2.84%, +1.69%] | 0.886 |
| S | +20d | 121,722 (3,992) | 81,429 (6,453) | −0.40% | −0.33% | +0.07% [−0.48%, +0.64%] | −0.60% | −0.52% | +0.08% [−0.36%, +0.56%] | 0.379 |
| S | +60d | 118,206 (3,981) | 80,006 (6,422) | −1.36% | −0.70% | +0.66% [−0.43%, +1.81%] | −2.03% | −1.88% | +0.15% [−0.88%, +1.37%] | 2.2e-09 |

## Conclusion (plain English)

**The classic result does not replicate in this data.** Over 2018–2025, trades by opportunistic insiders are not followed by meaningfully different abnormal returns than trades by routine insiders, at either 20 or 60 days.

**Purchases**
- At 20 days, the median goes in the expected direction: opportunistic +0.37% vs routine −0.17%, a difference of **+0.54 pp**.
- But the 95% CI (−0.40 to +1.31 pp) includes zero, and the mean points the other way (−0.19 pp).
- At 60 days, the two groups are almost identical: medians of −1.41% and −1.42%.

**Sales**
- If opportunistic sales carried bad news, returns after them would be *lower*. Instead the differences are about zero or slightly the wrong way: +0.04 pp at 20 days and +0.09 pp at 60 days (medians).
- None of the CIs exclude zero.

**Mann-Whitney U** reports "significant" p-values in two cases (P +20d p = 0.011; S +60d p = 6.8e-06). These come from treating 324k trades as independent. The S +60d case is also in the wrong direction. Once trades are grouped by insider, neither holds up.

**Year by year, the results are unstable.**

| Year | Cells where the CI excludes zero | Direction |
|---|---|---|
| 2018 | P +20d, and S +60d (mean) | Expected |
| 2019 | S +20d | Expected |
| 2023 | S at both horizons, and P +60d (mean) | Expected |
| 2025 | S +60d (median) | **Wrong** |
| 2020, 2021, 2022, 2024 | None | – |

Signs flip from year to year; for example, P +60d is −6.35 pp in 2024 and +6.16 pp in 2025. This looks like noise and market regime, not a stable effect.

**The robustness checks don't change the picture.**
- **(a) Excluding 10b5-1 plan trades:** removes about 38k trades (most of them routine sales) and makes no material difference.
- **(b) Officers and directors only:** every CI still includes zero.

So the result is not caused by pre-planned sales or by 10% owners and funds.

**Possible reasons, and what we would try next:**
1. **Benchmark.** Returns are measured against SPY only, so the abnormal return still includes size and beta effects. Many insider-traded stocks are small caps, which lagged SPY over this period (both groups' 60-day medians are negative). Beta-adjusted or size-matched returns (`FUTURE_WORK.md`) would reduce this noise.
2. **Unit of analysis.** We compare individual trades. The classic test builds monthly long-short portfolios and measures their returns. A portfolio test, or one observation per insider-month, would weight insiders more evenly.
3. **Sample.** For purchases, only about 1,100 routine and 2,200 opportunistic insiders are labeled, so the CIs are wide (±1–3 pp). That's too wide to detect an effect of a few tenths of a percent per month.
4. **Labels.** Labels are per insider and year and use trades of any type (P or S) to decide routine vs opportunistic. They also need three prior years of data, which leaves 73% of all 2015–2025 trades as `insufficient_history`. Classifying purchases and sales separately is a sensible variant to try.
5. **Period.** 2018–2025 includes COVID, the 2021 meme or small-cap rally and the 2022 drawdown. In some of those years, abnormal returns are dominated by market regime rather than insider information.

**Bottom line for InsiderWatch:** the routine/opportunistic label on its own doesn't separate informative from uninformative trades in this sample. Weighting the label lightly in `rule_score` (+15 / −10 points) is reasonable. Phase 4's strong alerts, which require a direction-matched material 8-K, rest on stronger evidence than the label does.
