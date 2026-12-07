# Phase 5e: 10b5-1 plan age, alerts v2, Ontrak/Peizer recheck

## Summary in plain English

- **We can date most plans.** We read the adoption date (or the latest amendment date) from the Form 4 footnotes.
  - It's found for **52%** of the 520k plan-flagged trades: about 43% of sales before 2023 and about 90% from 2024.
  - Plan age = days between that date and the trade.
- **Do young plans show more timing edge? Only partly.**
  - At the issuer level (so no single company dominates), plans 30–89 days old beat the placebo by **+10.8 pp**. That is higher than plans 180+ days old (+6.3 pp) and non-plan trades (+6.4 pp).
  - But plans 90–179 days old do about as well (+10.2 pp), and all the confidence intervals overlap.
  - Plans under 30 days old are too rare to judge: 130 hits from 40 issuers, a quarter of them Carvana.
  - So "young plans are clearly worse" is **not** proven. What the data does show is that **young plans are not reassuring**: they carry at least as much edge as non-plan trades.
- **Scoring v2 (`gold/alerts_v2`; `gold/alerts` is unchanged):**
  - A plan under 90 days old no longer gets the −15 "10b5-1 discount", and adds a small **+5** "young plan" score.
  - When an issuer has no prices, a linked 8-K counts as **"materiality unknown"** and gets a neutral score (2.87 points) instead of 0.
- **Effect:** **71 new strong-alert trades** (40 filings), **0 removed**.
  - All 71 come from the young-plan change. The materiality fallback is too small to push any trade over the line.
  - The placebo edge of strong alerts is unchanged: +56.1 pp in both v1 and v2. That number is circular by construction (see Step 3).
- **Peizer (Ontrak) is still not flagged.**
  - His plan was adopted **2021-05-10**, and the plan sales started **the next day**. All 171 plan lots are now marked young, and his rule score rises from at most 40 to at most 43.
  - He is still far from a strong alert: he needs 70 on the rule score, and his ML score (at most 34, needs 95) blocks him anyway.
  - We could not fetch Ontrak prices: Stooq's per-ticker download is behind a browser challenge, so we skipped it.

Scripts:
- `jobs/analysis/plan_age.py` (Step 1)
- `jobs/analysis/phase5e_plan_age.py` (Step 2 and the chart)
- `jobs/alerts_v2.py` (Step 3)
- `jobs/analysis/phase5e_v2_check.py` (Steps 3–4 checks)
- driver: `scripts/run_phase5e.sh`

Everything ran on YARN. Outputs on the master are in `~/iw_phase5e/`.

## Step 1: plan adoption dates (`gold/plan_age`)

**Method.**
- **Input:** for each plan-flagged trade (`plan_flags.plan_text`), the 10b5-1 footnotes it references and the filing's REMARKS.
- **Dates found:** "May 10, 2022" (also "May 10,2022"), "10 May 2022", "5/10/2022", "5/10/22" and "2022-05-10".
- **Each date is labelled by the last keyword in the 100 characters before it:**
  - *adopted*: adopt, entered into, establish, execut, dated, put in place, implement, sign, start, commenc;
  - *modified*: amend, modif;
  - *other*: terminat, expir, until, through, end. These are dropped.
- **Adoption date:** the latest adopted or modified date on or before the trade, so an amendment wins over the original adoption.
- **Parser fixes:** the first run missed "May 24,2019" (no space after the comma) and "plan started on". Both were fixed, and Step 1 was rerun.

**Result.** 268,219 of 520,394 plan trades (51.5%) have a date.
- **Amendments:** 0.5–6% of the dated trades use an amendment date (up to 11% for 2022 purchases).
- **Future dates only:** under 0.1% have only dates after the trade.

| Year | Sales: n | Sales: dated | Purchases: n | Purchases: dated | Median age (sales) |
|---|---:|---:|---:|---:|---:|
| 2015 | 36,205 | 42.7% | 2,846 | 34.8% | 167 d |
| 2016 | 27,283 | 41.8% | 3,536 | 25.1% | 168 d |
| 2017 | 30,919 | 47.4% | 1,618 | 60.6% | 150 d |
| 2018 | 38,644 | 41.5% | 18,215 | 4.7% | 150 d |
| 2019 | 39,217 | 43.9% | 11,197 | 4.4% | 141 d |
| 2020 | 55,025 | 43.3% | 1,914 | 29.0% | 146 d |
| 2021 | 82,572 | 45.0% | 1,934 | 27.2% | 165 d |
| 2022 | 37,538 | 43.8% | 2,354 | 39.6% | 158 d |
| 2023 | 33,929 | 71.8% | 1,100 | 84.4% | 182 d |
| 2024 | 46,180 | 90.3% | 1,314 | 96.1% | 193 d |
| 2025 | 45,058 | 88.7% | 1,531 | 98.2% | 208 d |

- **2023 jump:** after the 2023 rule, companies started stating the adoption date in almost every plan footnote.
- **Cooling-off visible:** the median age rises and young plans almost disappear. Plans under 90 days old fell from 49,376 trades before April 2023 to 2,034 after.

| Plan age | Before 2023-04-01 | After |
|---|---:|---:|
| < 30 d | 6,371 | 208 |
| 30–89 d | 43,005 | 1,826 |
| 90–179 d | 43,328 | 43,959 |
| 180+ d | 70,680 | 58,842 |

**10 random parsed examples** (trade date → parsed date, kind, age):

| Trade | Parsed date | Age | Footnote |
|---|---|---:|---|
| 2019-09-05 | 2019-08-06 adopted | 30 d | "…pursuant to a Rule 10b5-1 trading plan adopted by the reporting person on August 6, 2019." |
| 2017-08-21 | 2015-09-10 adopted | 711 d | "…Rule 10b5-1 trading plan adopted by the reporting person on September 10, 2015." |
| 2019-12-02 | 2019-11-21 adopted | 11 d | "…Rule 10b5-1 trading plan adopted on November 21, 2019." |
| 2019-01-29 | 2017-11-02 adopted | 453 d | "…Rule 10b5-1 Stock Trading Plan entered into by the Reporting Person on November 2, 2017." |
| 2018-06-12 | 2017-05-10 adopted | 398 d | "…Rule 10b5-1 trading plan adopted by the reporting person on May 10, 2017." |
| 2015-02-13 | 2014-12-16 adopted | 59 d | "…Sell-to-Cover Rule 10b5-1 trading plan adopted … on December 16, 2014 to pay withholding taxes … vesting … on February 12, 2015." |
| 2024-09-03 | 2024-03-14 adopted | 173 d | "…executed pursuant to a 10b5-1 plan put in place by the Reporting Person on March 14, 2024." |
| 2015-09-01 | 2015-03-15 adopted | 170 d | "…Rule 10b5-1 trading plan adopted by the reporting person on March 15, 2015." |
| 2025-03-17 | 2024-12-11 adopted | 96 d | "…transactions undertaken on March 17, 2025 pursuant to a preexisting Rule 10b5-1 trading plan … entered into on December 11, 2024." |
| 2024-02-09 | 2023-08-31 adopted | 162 d | "…undertaken on February 9, 2024 pursuant to a preexisting Rule 10b5-1 trading plan … entered into on August 31, 2023." |

All 10 are correct. In the sell-to-cover example, the vesting date and the trade date are correctly ignored: they have no adoption keyword in front of them.

**Why the rest have no date** (from 6 random unparsed examples):
- Most footnotes simply never give a date ("…pursuant to a 10b5-1 plan at prices ranging from…", "…trading plan adopted by the Reporting Person.").
- **One known miss:** "irrevocable election made on November 21, 2024" (a sell-to-cover election). Neither "election" nor "made" is in the keyword list.

## Step 2: does plan age matter?

**Method.** The Phase 5c clustered placebo, 100 seeds, run separately for each plan-age bucket.
- **Placebo dates:** each (issuer, date, direction) cluster of trades moves together to a random date.
- **Direction match:** trades with a material linked 8-K 1–30 trading days later, where the trade was on the right side (buy before a rise or sell before a fall).
- **Two kinds of edge:**
  - **Trade-weighted edge** = real direction-match rate − placebo mean (± 1.96 × placebo SD).
  - **Issuer-weighted ("paired") edge** = the average across issuers of (that issuer's real rate − its pooled placebo rate), with a 2,000-draw issuer bootstrap CI. Each issuer counts once, so one company can't dominate.

| Bucket | Trades | Hits | Real | Placebo | Trade edge (z) | Issuers | Top 1 / top 3 share of hits | Issuer edge (z) | Paired issuer edge (95% CI) |
|---|---:|---:|---:|---:|---|---:|---|---|---|
| plan < 30 d | 6,295 | 130 | 44.6% | 36.9% | +7.7 (1.1) | 40 | 24% / 42% (Carvana, Milestone Scientific, L.B. Foster) | +12.2 (2.8) | +5.2 [−10.1, +20.0] |
| plan 30–89 d | 43,978 | 2,802 | 57.4% | 40.1% | **+17.3 (6.1)** | 253 | 19% / 28% (Boston Beer, Adaptive Bio, Cerence) | +9.3 (5.8) | **+10.8 [+5.8, +15.7]** |
| plan 90–179 d | 86,411 | 9,321 | 41.4% | 39.8% | +1.5 (0.9) | 529 | 16% / 29% (Strategy, Atlassian, Meta) | +9.9 (8.1) | +10.2 [+6.6, +13.7] |
| plan 180+ d | 128,415 | 10,542 | 52.4% | 42.1% | +10.2 (7.3) | 556 | 15% / 23% (Atlassian, Moderna, Carvana) | +6.7 (5.4) | +6.3 [+3.2, +9.4] |
| plan, no date | 250,152 | 13,137 | 46.7% | 43.0% | +3.7 (3.3) | 528 | 3% / 8% | +8.9 (8.6) | +7.6 [+4.8, +10.7] |
| non-plan | 690,862 | 28,917 | 56.5% | 46.8% | +9.8 (15.4) | 1,907 | 4% / 10% | +6.9 (12.6) | +6.4 [+4.6, +8.3] |

![Edge by plan-age bucket](phase5e_plan_age.png)

**Does the data support "young plans have a bigger edge"? Partly, and weakly.**
- **For it:** 30–89-day plans have the biggest trade-weighted edge (+17.3 pp, z 6.1). Their issuer-level edge (+10.8 pp) is above mature 180+ plans (+6.3 pp) and non-plan trades (+6.4 pp). It is not driven by one company (top issuer 19%).
- **Against it:**
  - 90–179-day plans have the same issuer-level edge (+10.2 pp). Their low trade-weighted edge (+1.5 pp) is pulled down by a few heavy sellers (Strategy, Atlassian, Meta).
  - Under-30-day plans are the "youngest" group but too thin to say anything: CI −10 to +20.
  - All the issuer-level CIs overlap, so we cannot claim a clean age gradient.
- **What is supported:** a young plan is **no reason to relax**. At every age, plan trades show at least as much timing edge as non-plan trades. Young plans in particular show plenty.
- **Caveat:** almost all young plans are from before April 2023. The cooling-off rule nearly removed them afterwards, so this is mostly a pre-rule finding.

## Step 3: scoring v2 (`gold/alerts_v2`)

**Changes.** All other rule parts, the ML score and the strong-alert cutoffs (rule ≥ 70 and ML ≥ 95) are the same as v1.

1. **Young plan:**
   - `plan` = checkbox OR footnote/REMARKS plan flag; `young_plan` = `plan` and `plan_age_days < 90`.
   - A young plan gets **no 10b5-1 discount** (v1: −15 if the checkbox is ticked) and **+5** for `rs_young_plan`.
   - **Why +5:** Step 2 supports removing the discount: young plans' edge is ≥ non-plan's. It only weakly supports an extra penalty: 30–89 d is about 4 pp above 180+ and non-plan at the issuer level, but no different from 90–179 d.
   - So +5 is a third of the smallest full v1 component (15) and well below the 40-point event part. It was chosen from Step 2 only, not from Peizer.
   - **Discount scope kept as v1:** the −15 discount still applies to the checkbox only.
     - A first run had also applied it to footnote-only plans. That removed 994 v1 strong alerts, an unrequested change that would have hidden the effect of the two asked-for changes.
     - Phase 5d hints that footnote-only plans after 2023 may deserve a discount (−7.5 pp edge), but that is left for later.
2. **Materiality unknown:**
   - `materiality_unknown` = a linked 8-K exists but its materiality is null (no prices; 94% are `price_flag = no_close`). That covers 228,619 trades.
   - v1 scored these as "not material" (0 points). v2 gives the **neutral expected value**: the average event score of linked trades whose materiality *is* known, which is **2.87 points**.
   - It is low because most linked 8-Ks are not material.

**v1 vs v2**

| | v1 | v2 | New in v2 | Removed in v2 |
|---|---:|---:|---:|---:|
| Strong-alert trades | 3,105 | 3,176 | 71 | 0 |
| Strong-alert filings | 1,855 | 1,895 | 40 | 0 |

- **Where the 71 new trades come from:** all are young-plan trades with known materiality. 19 lost the v1 checkbox discount; 52 had no checkbox (pre-2023) and gained the +5.
- **The materiality fallback added none:** 2.87 points can't lift a trade that lacks the 40-point event part to 70.

**Top 10 new strong-alert filings** (all sales; every one has a material 8-K after it, in the trade's direction):

| Filing | Ticker | Insider (role) | First date | Lots | Value | Rule v1 → v2 | ML | Plan age |
|---|---|---|---|---:|---:|---|---:|---:|
| 0001371285-23-000089 | TRUP | Michael Doak (director) | 2023-03-28 | 1 | $0.11M | 62.0 → 82.0 | 99.9 | 32 d |
| 0001415889-23-006696 | PTCT | David P. Southwell (director) | 2023-04-17 | 2 | $0.58M | 58.5 → 78.5 | 99.9 | 52 d |
| 0001415889-23-008704 | PTCT | Emma Reeve (director) | 2023-05-22 | 6 | $0.58M | 58.4 → 78.4 | 99.8 | 87 d |
| 0001179110-20-008105 | TDOC | William H. Frist (director) | 2020-07-06 | 2 | $2.36M | 69.9 → 74.9 | 98.9 | 61 d |
| 0001209191-21-017536 | KLRS | Juan Vera (director) | 2021-03-01 | 9 | $2.45M | 69.7 → 74.7 | 96.9 | 88 d |
| 0001209191-21-061173 | ESTC | Shay Banon (officer) | 2021-10-18 | 8 | $28.37M | 69.4 → 74.4 | 98.0 | 48 d |
| 0001209191-21-005222 | ADPT | Harlan S. Robins (officer) | 2021-01-19 | 8 | $6.76M | 69.1 → 74.1 | 97.6 | 39 d |
| 0001231919-25-000564 | HOWL | Ansbert Gadicke (10% owner) | 2025-11-26 | 3 | $0.14M | 54.0 → 74.0 | 100.0 | 63 d |
| 0001179110-20-008013 | TDOC | William H. Frist (director) | 2020-07-02 | 1 | $2.10M | 69.0 → 74.0 | 99.0 | 57 d |
| 0001140361-18-019604 | QUAD | Kathryn Quadracci Flores (director) | 2018-04-23 | 3 | $1.87M | 68.9 → 73.9 | 97.9 | 31 d |

- **Two kinds of jump:**
  - The +20 jumps (TRUP, PTCT, HOWL) are checkbox plans that lost the −15 discount and gained +5. They are from 2023 and later. The TRUP and two PTCT plans work out to an adoption date of **2023-02-24**, three days before the cooling-off rule took effect (2023-02-27). That let these directors trade 32–87 days later under the old rules. HOWL's Gadicke is a 10% owner, not an officer or director, so the 90-day officer/director cooling-off does not apply to him.
  - The +5 jumps are pre-2023 footnote plans that were just under 70.
- **These are leads, not findings.** A young plan plus a material 8-K after the trade is a pattern worth a look, not evidence of wrongdoing.

**Placebo edge for strong alerts, v1 vs v2** (clustered placebo, 100 seeds):

| Group | Trades | Real direction match | Placebo | Edge | z |
|---|---:|---:|---:|---:|---:|
| Strong v1 | 3,105 | 99.84% | 43.69% | +56.15 pp | 18.2 |
| Strong v2 | 3,176 | 99.75% | 43.61% | +56.13 pp | 18.1 |
| New in v2 only | 71 | 95.77% | 42.14% | +53.64 pp | 2.6 |
| All trades | 1,206,113 | 51.69% | 44.17% | +7.52 pp | 12.6 |

- **Result:** the edge is **the same** in v1 and v2: +56.1 pp. The 71 new trades are at about the same level (+53.6 pp, z 2.6).
- **Caveat: this is circular.** A strong alert needs the 40-point event part, i.e. a material 8-K in the trade's direction. So the real direction match is close to 100% by construction.
- **What it does show:** v2 adds trades of the same kind without diluting the group. It is **not** independent evidence that v2 detects better.

## Step 4: Ontrak / Terren Peizer recheck

All 180 of his OTRK sale lots (owner CIK 904534, issuer CIK 1136174; $30.31M) are in `~/iw_phase5e/v2/peizer_v1_v2.csv`.

**Plan age.** 171 lots have the plan footnote, and the date parser found the adoption date for all 171:

| Plan adopted | Lots | First sale | Last sale | Plan age at sale |
|---|---:|---|---|---|
| **2021-05-10** | 126 | **2021-05-11** | 2021-07-20 | 1–71 d |
| 2021-08-13 (a new plan) | 45 | 2021-08-16 | 2021-09-28 | 3–46 d |
| no plan footnote | 9 | 2021-05-10 | 2021-08-11 | – |

- **Cooling-off:** the first plan sale was **one day after adoption**, the zero-cooling-off pattern the 2023 rule targets.
- **All young:** every one of the 171 plan lots is under 90 days old, so all get the young-plan treatment.
- **No discount to remove:** none of them had the v1 discount, since the checkbox didn't exist in 2021. So the young-plan change only adds +5.

**Scores by month (v1 → v2):**

| Month | Lots | Value | Young plan | Materiality unknown | Max rule v1 | Max rule v2 | Max ML | Strong v1 / v2 |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| 2021-05 | 35 | $7.51M | 33 | 0 | 30.0 | 30.0 | 28.5 | 0 / 0 |
| 2021-06 | 63 | $10.26M | 63 | 13 | 27.1 | 32.1 | 18.8 | 0 / 0 |
| 2021-07 | 30 | $4.18M | 30 | 30 | 27.4 | 35.3 | 12.4 | 0 / 0 |
| 2021-08 | 31 | $5.26M | 24 | 31 | 40.5 | 43.3 | 33.9 | 0 / 0 |
| 2021-09 | 21 | $3.10M | 21 | 11 | 31.3 | 39.2 | 18.7 | 0 / 0 |
| **All** | **180** | **$30.31M** | **171** | **85** | **40.45** | **43.32** | **33.86** | **0 / 0** |

- **Overall:** the mean rule score goes from 20.5 to 26.6. That is +4.75 from the young-plan part and +1.36 from the materiality fallback (85 lots link to an 8-K whose materiality is unknown).
- **The lots just before the 2021-08-19 Item 7.01 8-K:** the six lots on 2021-08-16..18 (plan age 3–5 days, 1–3 days before the 8-K) go from 29–34 to 37–41.
- **Still no strong alert, for two reasons:**
  1. **Rule score:** the 40-point event part needs prices to judge materiality. With a fallback of only 2.87, he can't come near 70.
  2. **ML score:** at most 34 (needs 95). The model sees about 180 ordinary mid-sized lots. The v2 rule changes do not touch the ML score.
- **Not tuned to Peizer:** we did not change anything to catch him. The weights come from Step 2.

**OTRK prices: blocked, skipped.**
- Stooq's per-ticker CSV (`https://stooq.com/q/d/l/?s=otrk.us&i=d`), requested once with the User-Agent `NYU CS-GY6513 va2652@nyu.edu`, returned a JavaScript proof-of-work browser challenge instead of data. We did not try to get around it.
- So no supplemental price table was built, and Peizer's abnormal returns and 8-K materiality stay unknown.
- **What the prices might change:** if the 2021-08-19 8-K turned out material with a negative move, his August lots would get the 40-point event part. Their rule score would reach roughly 75, but the ML score would still keep them below a strong alert.
- A second price source (FUTURE_WORK: "Second price source") is still the main fix.

## Takeaways

1. **Plan age is extractable and informative,** but the "young = worse" story is weaker than hoped. Young plans are clearly *not reassuring*, but they are not clearly worse than plans 3–6 months old.
2. **v2 is a modest, defensible change:** +71 strong-alert trades, none removed, same placebo profile.
3. **The materiality fallback is honest but toothless.** An unknown 8-K is worth only about 3 points on average. Real coverage needs real prices.
4. **Peizer shows the limits.** InsiderWatch now *sees* his zero-cooling-off plan (plan age 1 day), but the strong-alert rule still depends on prices we don't have and on an ML score that finds his sales ordinary. A reviewer-facing "young plan" flag, shown alongside the scores, would surface him even without a strong alert.
