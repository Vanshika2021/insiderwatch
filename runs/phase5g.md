# Phase 5g: trading around earnings (blackout) and 10b5-1 plans before vs after 2023

Run on 2026-12-14 on YARN with `scripts/run_phase5g.sh` (`IW_RUN=full`): `jobs/analysis/phase5g_earnings.py` 418 s, `jobs/analysis/phase5g_plan_returns.py` 420 s. Only existing tables are read and nothing is written to HDFS. Outputs are in `~/iw_phase5g/{earnings,plan}` on the master. Unit tests: `tests/test_phase5g.py`.

**Reused:** the Phase 5c placebo (`placebo.py`: same 1,206,113 trades, 100 seeds, clustered draws so an (issuer, day, P/S) cluster moves together), the 5e issuer statistics (`issuer_hits`, `issuer_stats`), `gold/plan_flags` (the plan flag, from footnotes) and `gold/plan_age` (adoption dates), and `gold/trade_returns`.

**Sanity check:** the trade-weighted plan/non-plan edges reproduce Phase 5d exactly (+7.90 / +11.08 / +2.95 / +7.29 pp).

**Runs:** the step-2 job was rerun twice after two bugs in the new returns code. First, winsorizing turned a *missing* return into the 1st-percentile value. Second, an insider with only missing returns in a cell made the whole bootstrap NaN. Both are fixed and tested. The bad outputs are kept on the master as `plan.nullbug` and `plan.nanbug`. One retry was also killed by the master's per-user memory cap (exit 137); the next attempt finished. The timing results were never affected.

## A. Do insiders avoid trading just before earnings?

**Method**
- **Earnings date:** the filing date of the issuer's 8-K with item 2.02 (8-K only; 8-K/A refilings are skipped), mapped to day 0 on SPY's calendar.
- **Earnings calendar:** each trading day gets "days since the last" and "days until the next" earnings 8-K, if the two are at most 126 trading days apart. 12.2% of trades fall outside such a calendar and are left out of the shares below.
- **Windows:**
  - **pre 1–20**, the blackout proxy: the last 20 trading days before earnings;
  - **day 0**;
  - **post 1–20**, the open window;
  - **mid**, everything else;
  - **pre 1–40**, a sensitivity check.
- **Chance baseline:** the placebo. Each cluster is moved to a random day within ±365 days, and its window is recomputed there, so the baseline follows each issuer's own reporting calendar.

### Share of trades in each window, real vs chance

| Group | Trades | pre 1–20 real / chance (ratio) | pre 1–40 real / chance (ratio) | post 1–20 real / chance (ratio) |
|---|---:|---|---|---|
| All | 1,059,215 | 18.7% / 33.8% (**0.55×**) | 48.2% / 65.5% (0.74×) | 50.8% / 31.5% (1.61×) |
| Non-plan | 568,449 | 11.1% / 33.3% (**0.33×**) | 38.9% / 65.0% (0.60×) | 61.6% / 31.6% (**1.95×**) |
| Plan | 490,766 | 27.4% / 34.4% (0.80×) | 59.0% / 66.0% (0.89×) | 38.3% / 31.5% (1.22×) |
| Non-plan, before 2023-04-01 | 443,372 | 10.9% / 33.2% (0.33×) | 38.9% / 64.8% (0.60×) | 61.9% / 31.8% (1.95×) |
| Non-plan, from 2023-04-01 | 125,077 | 11.7% / 33.7% (0.35×) | 38.9% / 65.9% (0.59×) | 60.6% / 30.9% (1.96×) |
| Plan, before | 382,722 | 27.9% / 34.5% (0.81×) | 59.0% / 66.0% (0.89×) | 38.3% / 31.5% (1.21×) |
| Plan, from | 108,044 | 25.8% / 33.8% (0.76×) | 59.3% / 66.1% (0.90×) | 38.5% / 31.2% (1.23×) |
| Non-plan P / S | 192,047 / 376,402 | 0.42× / 0.29× | 0.67× / 0.56× | 1.82× / 2.01× |

Every real share in this table is outside all 100 placebo runs. Plan purchases alone (not shown) dip less: pre 1–20 is 0.84×, z = −2.4. The z-scores (−20 to −117) cluster only by issuer-day, so they overstate certainty, but the effect sizes are large.

![Trading activity around earnings](phase5g_earnings.png)

### Timing edge by window (direction match before material 8-Ks, real − placebo)

| Window | All | Non-plan | Plan |
|---|---|---|---|
| pre 1–20 | +6.9 pp (z 7.9) | +8.9 (9.1) | +6.8 (5.6) |
| post 1–20 | +11.2 (7.1) | +11.8 (5.7) | +7.4 (3.6) |
| mid | +4.9 (4.4) | +7.1 (5.9) | +4.2 (2.6) |
| pre 1–40 | +7.1 (10.7) | +10.9 (16.3) | +5.5 (6.0) |

## B. 10b5-1 plan trades before vs from 2023-04-01

The plan flag is the footnote/REMARKS flag, as in 5d. After-period plans are split by adoption date (`plan_age`): **new-rule** if adopted or last amended on or after 2023-02-27 (cooling-off applies), **grandfathered** if earlier, and **undated** if no date was parsed.

### Timing edge (direction match before material 8-Ks)

| Group | Hits | Trade-weighted edge (z) | Issuers | Top issuer share | **Issuer-weighted paired edge [95% CI]** |
|---|---:|---|---:|---:|---|
| Plan, before | 22,852 | +7.90 (7.9) | 823 | 3% | **+9.2 [+6.8, +11.5]** |
| Non-plan, before | 17,936 | +11.08 (11.7) | 1,407 | 6% | +6.3 [+4.2, +8.4] |
| Plan, from | 13,080 | +2.95 (2.1) | 596 | 14% | **+6.1 [+3.2, +8.8]** |
| Non-plan, from | 10,981 | +7.29 (7.3) | 1,050 | 10% | +5.7 [+3.3, +8.1] |
| Plan, from: new-rule | 10,281 | +3.44 (2.2) | 475 | 15% | +6.0 [+2.9, +9.3] |
| Plan, from: grandfathered | 1,797 | −2.23 (−0.7) | 129 | 45% | +6.2 [−0.9, +12.6] |
| Plan, from: undated | 1,002 | +8.38 (2.9) | 131 | 10% | +6.5 [−0.4, +13.7] |

Issuer-weighted contrasts (joint issuer bootstrap, 2,000 draws):
- plan, after − before: **−3.1 pp [−6.7, +0.4]**
- difference-in-differences: **−2.5 pp [−6.9, +2.2]**
- new-rule plan − non-plan, after: +0.3 [−3.6, +4.2]

For context, Phase 5e's per-period results by plan age (trade-weighted): 90–179-day plans went from +7.0 to −1.2 pp, and 180+-day plans from +15.6 to +5.9 pp.

### Post-trade abnormal returns (means; insider bootstrap with insiders resampled jointly across groups, 1,000 draws)

**Sales** (an informed sale is followed by a *lower* return). There are 275k/218k plan/non-plan sales before and 104k/91k after.

| Measure | Plan − non-plan, before | Plan − non-plan, after | Diff-in-diff |
|---|---|---|---|
| ar_20 vs SPY | +0.41 [+0.13, +0.68] | +1.51 [+0.79, +2.26] | **+1.11 [+0.33, +1.93]** |
| ar_60 vs SPY | +0.54 [−0.07, +1.10] | +3.46 [+1.67, +5.34] | **+2.92 [+1.04, +4.81]** |
| ar_ew_60 | +0.66 [+0.12, +1.20] | +3.38 [+1.70, +5.25] | **+2.72 [+1.02, +4.64]** |
| ar_mm_60 | −2.61 [−3.64, −1.66] | −0.57 [−2.38, +1.24] | +2.04 [+0.05, +4.12] |

Two changes drive the after-period gap. Non-plan sales got better timed (ar_60 −1.1% → −2.8%), and new-rule plan sales got worse timed (+1.9%). Plan sales overall changed by only +1.2 [−0.4, +2.9].

**Purchases.** Only 3.4k plan purchases are in the after period. The results depend on the benchmark: for ar_60 the DiD is +3.7 [−0.6, +6.4] vs SPY, but −10.1 [−17.0, −6.0] under the market model. So no conclusion is drawn for purchases.

![Plan vs non-plan](phase5g_plan.png)

## Plain-English conclusion

1. **The blackout dip is real and large.**
   - Non-plan insiders make only 11% of their trades in the 20 trading days before an earnings 8-K, where chance would give 33% (a third of the expected rate).
   - They make 62% in the 20 days after, about twice chance.
   - The 40-day check gives the same picture (39% vs 65%).
   - Plan trades dip much less (0.80×), as expected, because plans may trade during blackouts. Even so, they lean toward post-earnings windows.
   - Nothing changed after 2023.
   - This confirms directly what Phase 5c inferred from the lower hit rate.
2. **Blackouts don't remove the timing edge.** Trades in every window, including the few made in the 20 days before earnings, still beat chance on direction (+6.9 pp).
3. **The smaller 10b5-1 edge after 2023 is only partly supported.**
   - The trade-weighted drop (+7.9 → +2.95 pp) reproduces.
   - With each issuer counted once, the plan edge goes from +9.2 to +6.1 pp. That decline is not statistically significant (−3.1, CI −6.7 to +0.4).
   - Relative to non-plan trades, the difference-in-differences is −2.5 pp, with a CI from −6.9 to +2.2.
   - Plans adopted under the new rule still beat chance by +6.0 pp (issuer-weighted), the same as non-plan trades (+5.7).
   - So most of the headline drop came from a few heavy multi-lot plan sellers (Atlassian and MicroStrategy per Phase 5d; the top issuer here holds 14% of after-period plan hits), not from a broad change.
4. **Returns point weakly the same way for sales.**
   - After 2023, plan sales are followed by returns 2.9 pp (60-day, vs SPY) higher than non-plan sales, relative to before. That means they look less like informed selling. The result holds against SPY and the equal-weighted index, and barely under the market model.
   - But more than half of it (−1.7 of 2.9 pp) comes from non-plan sales getting better timed, not from plan sales getting worse.

**Caveats**
- The 2.02 filing date stands in for the earnings release. There are no real blackout calendars: company windows vary, and some firms pre-announce.
- The share z-scores cluster only by issuer-day, so they are overstated. The 5c–5e caveats also apply: plan disclosure was voluntary before 2023, the placebo doesn't match on price path, and there is no size-matched benchmark.
- After-period plan purchases are too few to judge. Many cells were compared, so single marginal CIs (e.g. the ar_mm_60 DiD) should not be over-read.
