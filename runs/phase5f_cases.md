# Phase 5f: closing the gaps on the three SEC cases

## Summary in plain English

We tried three fixes. Each was applied to **all 1.2M trades**, none was tuned to the three people, and each is judged by what it adds to a reviewer's list and whether the trades it flags beat the placebo.

| Fix | What it adds on all trades | Placebo edge of the new trades | Peizer | Verdict |
|---|---|---|---|---|
| **1. Second price source** (Yahoo, 8 validated tickers) | 987 trades gain prices (940 get a 5-day return); 845 8-Ks get a return (133 material). **0** new strong alerts | – (no new strong alerts) | **No change.** Yahoo has no Ontrak data | Keep the data. Too small to matter |
| **2. Campaign strong alert** | 916 new campaigns, **8,999 new filings, about 818 a year**, on top of v2's 172 a year | +25.7 pp (z 13.1). Partly built in, like v2 | Campaign ML **97.7** (was ≤ 34 per lot), but campaign rule 52.9 < 70. **Not flagged** | **Don't adopt as a strong alert:** it multiplies the list by about 5.7× and still misses Peizer |
| **3. `review_young_plan` flag** (plan traded within 30 days of adoption, campaign above the 95th percentile, $11.2M) | 169 campaigns; **1,980 new filings, about 180 a year**, almost all before 2023 (2 in 2024, 11 in 2025) | **−37.6 pp** (z −4.3) on 131 hits. These trades are *not* better-timed than chance | **Flagged: all 180 of his 2021 sale lots** | **Keep only as a separate compliance flag.** It finds the "no cooling-off, very large" pattern, not informed timing |

- **Peizer (Ontrak):**
  - Only Fix 3 flags him.
  - Fix 2 now sees his $30.3M, 180-lot campaign as highly unusual (ML 97.7). But the rule score still can't count the 40-point event part, because there are no Ontrak prices anywhere we're allowed to fetch.
  - **The honest result:** we can show him to a reviewer as a "young plan, very large campaign" item, but not as a strong alert.
- **Peterman (Comtech):**
  - He made no Form 4 trades near March 2024. His only trades are two purchases in 2023.
  - The company timeline (chart) shows six insiders buying in 2023 and **no insider trades at all** before the large negative 8-Ks of March 2024.
  - Nothing to flag. Form 4 can't see trades that were never reported.
- **Garelick (DWAC):**
  - He never reported a trade, so there is no Form 4 trade data to score.
  - What would catch this: unusual stock or options volume before the 2021-10-21 merger 8-K (ar_5 +629%). We don't have that data.
- **Strong alerts on all trades: unchanged at 3,176 trades / 1,895 filings** (v2 vs after the price fix). The alert list is not flooded, because Fixes 2 and 3 are kept out of `strong_alert`.

Scripts:
- `scripts/fetch_supplement_prices.py` (laptop download)
- `jobs/analysis/phase5f_missing.py`, `phase5f_prices.py`, `phase5f_campaigns.py`, `phase5f_check.py`, `phase5f_chart.py`
- driver: `scripts/run_phase5f.sh`

Run on 2026-12-10 on YARN (`IW_RUN=full`): prices 292 s, campaigns 260 s, checks 346 s. Local outputs on the master are in `~/iw_phase5f/`.

**New tables** (under `shared/full/`; nothing existing was changed):

| Path | Contents |
|---|---|
| `silver/silver_prices_supplement` | Yahoo closes for the 8 validated tickers (14,659 rows), only around each issuer's trades |
| `gold/event_returns_supplement` | 919 8-Ks of those issuers that had no returns (845 with ar_5) |
| `gold/trade_returns_supplement` | Their 987 no-price trades, with ar_5/20/60 |
| `gold/alerts_5f` | `alerts_v2` with those issuers re-linked and rescored (`price_fix`; v2 values kept as `*_v2`) |
| `gold/campaign_alerts`, `gold/campaign_lots` | 358,145 campaigns with scores and flags; trade → campaign |

## Fix 1: second price source

**The gap.**
- **Size:** 321,410 trades in `alerts_v2` have `price_flag = no_close`, about 26% of all trades ($504.6B, across 5,313 ticker/issuer pairs).
- **Biggest by value:** mostly acquired or delisted companies (INC Research, Ceridian, Michaels, PPD, VMware, …).
- **Download:** we took the top 300 by trade value, plus OTRK.

**Download (Yahoo Finance via yfinance).**
- **How:** run on a laptop for this course project's educational use, one request per second, sequential. The raw CSV is not in git.
- **Result:** of 301 tickers, **52 returned prices**, 247 returned nothing (Yahoo drops most delisted symbols) and 2 symbols were malformed.
- **Retry:** 25 failed with "data doesn't exist for startDate", so we retried them once with full history.
- **Possible block:** the retry returned "no data" even for tickers still listed (Masimo, Jamf, Clearwater Analytics). That looks like rate-limiting or a block, so **we stopped** and did not work around it.
- **Ontrak:** OTRK returned no data ("possibly delisted"). The SEC company-tickers file has no current ticker for CIK 1136174 either. **No Ontrak prices.**

**Validation.** A symbol can belong to a different company today, so every ticker was checked against **its own Form 4 trades**:
- **Match rule:** on trade dates with a Yahoo close, the trade price must be within 10% of the close (or of a split factor 2–100, the `silver_trades` split rule).
- **Keep rule:** keep the ticker if at least 3 trade dates were checked and at least 60% match.
- **What was checked:** 36 of the 52 symbols already exist in Stooq (so their gap is not a missing symbol) and were left out, to avoid mixing sources. 16 were checked: **8 accepted, 7 rejected** (match 0–39%, e.g. CNTM 20%, TRTN-PA 18%, PTN 39%), and 1 had no overlapping dates.

| Accepted | Issuer CIK | Trades | Trade value | Dates checked | Match |
|---|---:|---:|---:|---:|---:|
| TSEOQ | 1519061 | 197 | $11.33B | 123 | 100% |
| LESLQ | 1821806 | 66 | $2.94B | 24 | 100% |
| LNWO | 750004 | 141 | $0.91B | 89 | 94% |
| ADAPY | 1621227 | 243 | $0.57B | 77 | 95% |
| CMBMF | 1738177 | 79 | $0.55B | 45 | 93% |
| RRTS | 1440024 | 158 | $0.47B | 146 | 100% |
| CNRLX | 1690996 | 4 | $0.42B | 3 | 100% |
| CPPTL | 1837671 | 99 | $0.42B | 58 | 100% |

**Effect on all trades.**

| | Count |
|---|---:|
| No-price trades of the accepted issuers | 987 |
| … that gain ar_5 / ar_20 | 940 / 928 |
| 8-Ks of those issuers given returns (with ar_5 / material) | 919 (845 / 133) |
| Trades whose link or score changed (`price_fix`) | 987 |
| Trades with "materiality unknown": v2 → after | 228,619 → 227,870 |
| New trades with rule_score ≥ 70 | 10 (none has ml_score ≥ 95) |
| **Strong alerts: v2 → after** | **3,176 → 3,176** (0 new, 0 removed) |

- **`ml_score` is unchanged.** The Isolation Forest of `jobs/alerts.py` is not saved, so it can't be re-applied to rescored trades.
- **Verdict:** the method is sound, but the free source covers few of the missing companies. A licensed source with delisted coverage (CRSP / WRDS) is still the real fix (FUTURE_WORK).

## Fix 2: campaign scoring

**Campaigns.**
- **Definition:** one insider's same-direction trades at one issuer, in date order; a gap of 30 or more calendar days starts a new campaign.
- **Size:** 358,145 campaigns. The median campaign is 1 lot; the mean is 3.4 lots and $6.2M.

**Features.** Total $, number of lots and trading days, days span, % of holdings (shares traded / holdings before the campaign, from `shares_owned_after`), plan flags, the first lot's plan age, role, and the best-linked 8-K.

**Scores.** The same parts and weights as `alerts_v2`, applied to the campaign:
- **rs_event and rs_proximity** come from the lot with the best link.
- **rs_size** compares the campaign total with the insider's median earlier campaign.
- **The 10b5-1 and young-plan parts** use any lot.
- **ML:** an Isolation Forest with the same settings as `jobs/alerts.py`, on campaigns of at least $10k (321,336 campaigns, 100,000 sampled to fit).
- **Strong rule:** `camp_strong` = campaign rule ≥ 70 and campaign ML ≥ 95.

**Result: 1,419 strong campaigns (33,397 lots, 10,010 filings).** 916 of them (30,911 lots, **8,999 filings**) are not already v2 strong alerts.

| Year | v2 strong filings | Extra filings from campaign strong |
|---|---:|---:|
| 2015 | 38 | 400 |
| 2016 | 38 | 501 |
| 2017 | 46 | 544 |
| 2018 | 108 | 915 |
| 2019 | 108 | 845 |
| 2020 | 356 | 1,362 |
| 2021 | 343 | 1,670 |
| 2022 | 196 | 1,079 |
| 2023 | 190 | 620 |
| 2024 | 194 | 471 |
| 2025 | 279 | 600 |
| **Per year** | **172** | **818** |

**Verdict:**
- **It floods the list:** the extra filings per year are about **4.8× v2's whole list**.
- **Edge:** their placebo edge (+25.7 pp, below) is real but partly built in, like v2's. A rule of 70 needs the event part, because all the other parts together reach at most 65.
- **Peizer:** still not flagged.
- **So we don't merge it into `strong_alert`.** `campaign_alerts` stays as a separate table for analysis.
- **Not tried:** a stricter cutoff could shrink the list, but picking it would be tuning, and we did not try.

## Fix 3: `review_young_plan` flag

**Rule:** a campaign is flagged if:
- some plan lot traded **≤ 30 days** after its plan's adoption (or amendment) date, and
- its total value is above the **95th percentile** of campaign totals ($11,235,742).

Both thresholds are as given in the task. They were not tuned. The flag is kept **separate** from `strong_alert`.

**Result:**
- **Size:** 169 campaigns (9,528 lots, 2,503 filings); **1,980 filings (159 campaigns) are new** to a reviewer, about **180 a year**.
- **Timing:** they cluster before the 2023 cooling-off rule. The new filings by year are 236, 193, 325, 335, 165, 214, 243, 185 and 74 for 2015–2023, then **2 in 2024 and 11 in 2025**. The rule nearly removed the pattern, as Phase 5e also showed.

## Validation on all trades: placebo edge

This is the Phase 5c clustered placebo (100 seeds). Materiality comes from `event_returns` plus `event_returns_supplement`.

- **Real / placebo** = the share of hits where the trade was on the right side of the 8-K, for the real date and for random dates.
- **Edge** = real − placebo.
- **"New"** = flagged by that fix and not by any earlier one.

| Group | Trades | Hits (material 8-K within 30 days) | Hit rate real / placebo | Real | Placebo [2.5–97.5%] | Edge | z |
|---|---:|---:|---|---:|---|---:|---:|
| All trades | 1,206,113 | 65,008 | 5.39% / 6.73% | 51.65% | 44.17% [43.1, 45.4] | **+7.48 pp** | 12.5 |
| v2 strong alerts | 3,176 | 3,176 | 100% / 22.04% | 99.75% | 43.61% [37.5, 49.5] | +56.13 pp | 18.1 |
| After price fix (strong) | 3,176 | 3,176 | 100% / 22.04% | 99.75% | 43.61% | +56.13 pp | 18.1 |
| Campaign strong (all lots) | 33,397 | 12,993 | 38.90% / 20.12% | 81.78% | 51.00% [47.7, 53.9] | +30.79 pp | 16.9 |
| **New from campaign strong** | 30,911 | 10,507 | 33.99% / 19.98% | 77.52% | 51.78% [48.3, 55.0] | **+25.74 pp** | 13.1 |
| `review_young_plan` (all lots) | 9,528 | 589 | 6.18% / 6.86% | 32.09% | 41.16% [33.7, 50.4] | −9.07 pp | −1.9 |
| **New from review flag** | 7,499 | 131 | 1.75% / 3.61% | 0.00% | 37.56% [20.2, 54.5] | **−37.56 pp** | −4.3 |
| Any of the three (after) | 41,586 | 13,814 | 33.22% / 17.18% | 81.90% | 50.45% [47.4, 53.3] | +31.45 pp | 18.0 |

- **Price fix:** it added no strong alerts, so it has no row of its own (the "new from price fix" group is empty).
- **Strong-alert and campaign rows are partly built in:** they need a material, direction-matched 8-K. They show the group isn't diluted, not that it detects better.
- **The review-flag rows are the honest test,** because the flag uses no 8-K. Its trades are followed by a material 8-K *less* often than random dates (1.75% vs 3.61%), and none of the 131 hits went in the trade's direction.
  - That fits large plan sales into rising news, not informed selling.
  - We did not break the 131 hits down by issuer, so a few companies may drive them.
- **Reviewer cost:** "any of the three" means 12,568 filings in total, about **1,143 a year** against v2's 172. Almost all of the increase comes from Fix 2.

## The three cases, before and after

| Case | Lots | v2: max rule / max ML / strong | After price fix | Campaign (rule / ML / strong) | `review_young_plan` |
|---|---:|---|---|---|---|
| **Peizer** (Ontrak), 2021 sales | 180 (+3 purchases in 2015 and 2017) | 43.3 / 61.6* / 0 | 43.3 / 61.6 / 0 (no prices, nothing changes) | **52.9 / 97.7 / no** (one campaign: 180 lots, $30.3M, 12% of holdings, plan age 1 day) | **Yes: 180 lots** |
| **Peterman** (Comtech) | 16 purchases (2023) | 28.0 / 70.9 / 0 | 28.0 / 70.9 / 0 | Jan 2023: 19.1 / 66.7 / no; Jun 2023: 28.0 / 49.2 / no | No |
| **Garelick** (DWAC) | 0 | – | – | – | – |

\*The 61.6 is from one of his 2015 purchases. His 2021 sales have at most 33.9 (Phase 5e).

**Peizer's campaign rule of 52.9 is made of:**
- event 2.87 (materiality unknown, so the v2 fallback)
- proximity 15
- size 15 (his largest campaign by far)
- role 15
- history 0
- young plan +5

The missing 40-point event part needs Ontrak prices.

![Case timelines](phase5f_cases.png)

- **Left (Ontrak):** 180 sale lots from the plan's adoption day onward (plan-footnoted from the next day), $30.3M in total; 8-K dates are marked, but their materiality is unknown.
- **Right (Comtech):** six insiders bought in 2023. No one traded before the March 2024 run of large negative 8-Ks (5.02 and 2.02 filings, ar_5 −19% to −41%).

## Takeaways

1. **Price coverage is the binding limit, and free sources can't close it.** Yahoo lacks most delisted names (including Ontrak) and started returning empty data mid-run. Validated prices for 8 companies changed 987 trades and no strong alerts.
2. **Campaign scoring sees what lot scoring misses.** Peizer's ML score goes from ≤ 34 to 97.7. As a strong alert, though, it would multiply a reviewer's load (+818 filings a year), so we left it as a separate view.
3. **`review_young_plan` catches Peizer at a modest cost** (about 180 filings a year historically, about 7 a year since 2024). But on all trades it shows **no** timing edge. It is a compliance flag for the zero-cooling-off pattern the 2023 rule targets, not evidence of trading on information. We recommend showing it next to the scores, labelled as such.
4. **Two of the three cases can't be found in Form 4 data.** Peterman made no trades near the news, and Garelick never reported any trades. Catching them would take other data (trading volume, options activity, broker records).

**To tell the team:**
- **Deeksha:** the second price source is limited. Yahoo has no data for OTRK, and only 8 of the 300 largest gaps passed validation.
- **For the report:** fixes 2 and 3 are kept out of `strong_alert`, for the reasons above.
