# Phase 5d, Part A: 10b5-1 plan trades before and after the April 2023 rule

**Question.** Phase 5c found something surprising: trades marked as 10b5-1 plan trades lined up with material 8-Ks *better* than other trades (+11.2 pp vs +1.4 pp). Plan trades are supposed to be uninformed. The SEC's amended Rule 10b5-1 took effect on **2023-04-01**. It added cooling-off periods before a new plan can trade, and a Form 4 checkbox for plan trades. Here we split trades by plan / non-plan and before / after that date, and rerun the Phase 5c placebo test on each group.

**Data and method.**
- **Data:** `shared/full`, 2015–2025. This is the same 1,206,113 trades as Phase 5c (price and value outliers excluded).
- **Placebo test:** the Phase 5c code, reused through `jobs/analysis/placebo.py`, with **clustered draws** and 100 seeds. All trades of one issuer, day and P/S move to the same random day within ±365 days, excluding ±30 trading days around the real date.
- **Metric:** the **direction-match rate**. Among trades followed within 30 trading days by a material 8-K, it is the share on the right side of the 8-K's move: purchases before a rise, sales before a fall.
  - **Edge** = real rate − mean placebo rate.
  - **z** = edge / SD of the 100 placebo rates.
- **Code and output:** `jobs/analysis/plan_flags.py`, `jobs/analysis/phase5d_10b51.py` and `scripts/run_phase5d.sh`. Everything ran on YARN: plan flags 230 s, placebo 268 s. Output is in `~/iw_phase5d` on the master.

## Defining "plan trade" for both periods

The checkbox (`aff_10b5_1`) only exists for filings from 2023-04-01. Before that it's null, so it can't define a "plan, before" group. Before 2023, plan trades were disclosed in **footnotes** instead, for example "The sale reported in this Form 4 was effected pursuant to a Rule 10b5-1 trading plan adopted by the reporting person on May 10, 2022."

`plan_flags.py` reads `FOOTNOTES.tsv`, `NONDERIV_TRANS.tsv` and the SUBMISSION Remarks for all 44 quarters and writes **`gold/plan_flags`** (a new path; nothing was overwritten). A trade is `plan_text = true` when:
- a footnote that **this trade's own** `*_FN` columns reference mentions 10b5-1 without a negation such as "not pursuant to", **or**
- the filing's Remarks do.

**Check against the checkbox** (trades dated 2023-04-01 or later, checkbox present):

| | Footnote: plan | Footnote: not plan |
|---|---:|---:|
| Checkbox ticked | 81,951 | 9,746 |
| Checkbox not ticked | 36,302 | 154,872 |

- **Ticked boxes:** the footnote flag finds 89% of them.
- **Footnote plan, box not ticked (36k):** the footnote does not overcall here. Read by hand, these are plan trades whose filers didn't tick the box, e.g. "This transaction was effected pursuant to a Rule 10b5-1 trading plan adopted by the Reporting Person on February 14, 2024."
- **So the footnote flag is the more complete record and the only one that covers both periods.** It is the main definition below, and the checkbox appears as a cross-check.

**Plan-flagged share by year:**
- **Sales:** 40–62% every year.
- **Purchases:** usually 4–10%. The exception is 2018–19 at 30–41%, which is real: mostly Rankin-family 10b5-1 purchase plans at Hyster-Yale ("Shares purchased pursuant to 10b5-1 plan").

## Results: direction match, real vs placebo (clustered, 100 seeds)

| Group | n trades | Trades before a material 8-K | Real | Placebo | **Edge** | z |
|---|---:|---:|---:|---:|---:|---:|
| Plan, before 2023-04-01 | 397,217 | 22,852 | 51.54% | 43.65% | **+7.90 pp** | +7.9 |
| Non-plan, before 2023-04-01 | 530,791 | 17,936 | 59.57% | 48.48% | **+11.08 pp** | +11.7 |
| Plan, from 2023-04-01 | 118,034 | 13,080 | 41.25% | 38.30% | **+2.95 pp** | +2.1 |
| Non-plan, from 2023-04-01 | 160,071 | 10,981 | 51.55% | 44.27% | **+7.29 pp** | +7.3 |

All four real rates are above all 100 placebo runs. For "plan, after", z is only 2.1.

![Edge by group](phase5d_10b51.png)

**Split by purchases (P) and sales (S):**

| Group | P: hits / edge / z | S: hits / edge / z |
|---|---|---|
| Plan, before | 641 / −11.06 pp / −4.1 | 22,211 / +8.51 pp / +8.4 |
| Non-plan, before | 9,241 / +10.36 pp / +7.2 | 8,695 / +9.00 pp / +7.8 |
| Plan, after | 621 / +18.40 pp / +5.0 | 12,459 / +1.95 pp / +1.4 |
| Non-plan, after | 3,334 / +4.17 pp / +3.2 | 7,647 / +8.58 pp / +6.3 |

**Other metrics:**
- **Signed 5-day event return** (sales sign-flipped), real vs placebo:
  - plan before −0.16% vs −4.31%
  - non-plan before +4.37% vs −0.95%
  - plan after −5.56% vs −6.79%
  - non-plan after +0.18% vs −3.41%
- **Hit rate** (share of trades followed by any material 8-K): real is below placebo in all four groups, as in Phase 5c (blackout windows).

### Cross-check: the checkbox (after period only)

| After 2023-04-01 | n | Hits | Edge | z |
|---|---:|---:|---:|---:|
| Checkbox ticked | 91,358 | 8,169 | +11.10 pp | +7.9 |
| Checkbox not ticked | 186,746 | 15,892 | +1.34 pp | +1.3 |

This reproduces Phase 5c's +11.2 / +1.4, and **it points the other way from the footnote split.** The reason shows up when the after period is split by both definitions:

| After 2023-04-01 | n | Hits | Edge | z | Top issuers, by share of hits |
|---|---:|---:|---:|---:|---|
| Footnote plan, box ticked | 81,760 | 7,410 | +10.88 pp | +7.2 | Meta 7%, CoreWeave 6%, Cumberland 4.5% |
| **Footnote plan, box not ticked** | 36,273 | 5,670 | **−7.51 pp** | −3.0 | **Atlassian 33%, MicroStrategy 25%**, Paycom 4% |
| No footnote, box ticked | 9,598 | 759 | +13.66 pp | +3.7 | |
| No footnote, box not ticked | 150,473 | 10,222 | +6.83 pp | +6.6 | CoreWeave 11% |

- **Ticked checkbox vs footnote:** plan trades with a ticked box do show a positive edge (+10.9 pp).
- **Where the drop comes from:** the footnote-plan group falls to +2.95 pp because of the 36k plan trades whose filers didn't tick the box. **58% of that subgroup's hits come from two issuers, Atlassian and MicroStrategy.**
  - At MicroStrategy, 5 insiders' scheduled plan sales landed right before 8-Ks with large *up* moves, so almost none match direction (0.3%).
  - Each Form 4 lot counts as one trade, so a few heavy multi-lot plan sellers swing the after-period cells.
- **The clustered z doesn't capture this.** It clusters by issuer-day, not by issuer, so these after-period z-scores overstate how sure we can be.

## Plain-English conclusion

- **Before April 2023, both groups beat chance, and non-plan trades beat it by more.**
  - Plan trades (per footnote) matched the direction of the next material 8-K 7.9 pp more often than random dates; non-plan trades did so 11.1 pp more often.
  - Both results are broad-based, with tens of thousands of hits each.
  - So even under the old rules, plan trades were less well-timed than other trades, but still better than chance. That fits the known problem the 2023 amendments targeted: plans could be adopted, changed or cancelled with no waiting period.
- **From April 2023, plan trades are timed worse than before, but the after-period answer depends on the definition.**
  - With the consistent footnote definition, the plan edge falls from +7.9 to +2.95 pp, close to the noise floor. Non-plan trades keep +7.3 pp. That is what the cooling-off rule is meant to produce.
  - With the official checkbox, ticked-box trades show +11.1 pp and unticked +1.3 pp. That is the Phase 5c "surprise", and it reverses the ranking.
  - The disagreement comes from roughly 36k after-period plan trades disclosed in footnotes but not ticked, concentrated in two issuers.
- **Verdict:** the data supports **"plan trades were less informative than non-plan trades before the rule, and the footnote-defined plan edge shrank afterwards."** It does **not** support a firm claim that plan trades became more or less informed after the rule. The after-period plan results rest on a handful of companies and on which disclosure you trust.
- **Next step:** an issuer-clustered (or issuer-weighted) version, so that Atlassian, MicroStrategy and CoreWeave each count as one observation, before drawing a firm after-period conclusion.

**Caveats:**
- **Disclosure was voluntary before 2023.** Plan footnotes weren't required, so some "non-plan, before" trades are undisclosed plan trades. That would *shrink* the before-period gap, so the true gap is probably larger.
- **The plan date isn't known.** "After" means the trade date is on or after 2023-04-01. Some of those trades were still executed under plans adopted before the rule. Only plans adopted or modified on or after 2023-02-27 must meet the new cooling-off periods, so the after group mixes old and new plans.
- **Placebo baselines differ by group,** from 38% to 48%. Compare edges, not raw rates.
