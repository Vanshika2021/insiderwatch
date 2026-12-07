# Phase 5d, Part B: SEC enforcement cases in our data

**Question.** For three known cases, can InsiderWatch find the insider's trades, and would it have flagged them?

**How we searched.** `jobs/analysis/cases.py` ran on YARN in 564 s. For each case it:
- searches **every raw Form 3/4/5 filing, 2015–2025, by reporting-owner name**, including all transaction codes, so filers without open-market trades still show up;
- finds the issuer in SUBMISSION;
- pulls that owner's P/S trades from `silver_trades` and `gold/alerts` (scores, linked 8-K, abnormal returns), plus the Phase 5d footnote plan flag (`gold/plan_flags`);
- lists the issuer's 8-Ks in the case window.

Full outputs are in `~/iw_phase5d/cases/*.csv` on the master.

**Reminders.**
- `strong_alert` = rule_score ≥ 70 and ml_score ≥ 95. Only 0.26% of all trades are strong alerts.
- `rule_score` gets its largest part (40 points) only when the linked 8-K is **material** (|ar_5| ≥ 16.6%) and the trade is on the right side of it. Materiality needs prices.
- Case details below come from the task description and the public record; everything else is what our data shows.

## Summary

| Case | In our data? | P/S trades found | Plan flag | rule_score | ml_score | strong_alert | Material 8-K after? | Abnormal return |
|---|---|---|---|---|---|---|---|---|
| **Ontrak / Terren Peizer** | **Yes.** Issuer CIK 1136174 (OTRK); owner CIK 904534, joint filer Acuitas Group Holdings | 180 sale lots, 2021-05-10 → 2021-09-28: 1,249,189 shares, **$30.3M** | Checkbox null (pre-2023); **footnote plan flag on 171 of 180 lots** | 15–40 (mean 20) | 0.02–34 (mean 7) | **No** (0 of 180) | **Unknown.** 85 lots link to an 8-K within 30 days, including 6 lots on 2021-08-16..18 one to three days before the **2021-08-19 Item 7.01 8-K**, but OTRK has no prices, so no 8-K can be judged material | **None** (`price_flag = no_close` on all 271 Ontrak trades) |
| **Comtech / Ken Peterman** | **Partly.** Issuer CIK 23197 (CMTL); owner CIK 1575173 | **None near March 2024.** His only Comtech open-market trades are purchases: 15 lots on 2023-01-11 (44,000 sh, $560,893) and 1 lot on 2023-06-13 (5,400 sh, $50,328). His last Comtech Form 4 was filed 2023-09-13 | Not flagged; June 2023 checkbox = false | 15 (Jan), 28 (Jun) | ≤ 46 (Jan), 71 (Jun) | **No** | Jan: none linked. Jun: linked 8-K, direction matches, not material | Jan: ar_20 +21.5%, ar_60 −10.6%. Jun: ar_20 −5.1%, ar_60 +3.0% |
| **DWAC / Bruce Garelick** | **Filer, no trades.** Issuer CIK 1849635 (DWACU, now DJT); owner CIK 1877037 | **None.** One Form 3 (filed 2021-09-02, as director) with no transaction rows, and no Form 4 in any 2015–2025 data set | – | – | – | – | – | – |

## Ontrak / Terren Peizer (10b5-1 sales, May–Aug 2021)

**Trades by month.** All are sales of OTRK by Peizer (role: officer; he is also director and 10% owner), filed jointly with Acuitas Group Holdings:

| Month | Lots | Shares | Value | Footnote plan flag | Max rule_score | Max ml_score |
|---|---:|---:|---:|---:|---:|---:|
| 2021-05 | 35 | 243,572 | $7.51M | 94% of lots | 30.0 | 28.5 |
| 2021-06 | 63 | 303,294 | $10.26M | 100% | 27.1 | 18.8 |
| 2021-07 | 30 | 139,063 | $4.18M | 100% | 27.4 | 12.4 |
| 2021-08 | 31 | 279,693 | $5.26M | 77% | 40.5 | 33.9 |
| 2021-09 | 21 | 283,567 | $3.10M | 100% | 31.3 | 18.7 |

- **Before the 7.01 8-K:** $25.6M (830,622 shares) was sold before 2021-08-19, the date of the Item 7.01 8-K.
- **Plan flag:**
  - The two **2021-05-10** lots ($2.73M) carry no plan footnote.
  - From **2021-05-11** every lot carries the plan footnote.
  - The 7 lots on 2021-08-11 come from a separate filing without the footnote.

**Verdict.** InsiderWatch **finds every one of Peizer's Ontrak sales, but would not have flagged them.**
- **Main reason (a data gap):** Ontrak has no price series in our Stooq data, so:
  - the 8-Ks after the sales (including the 2021-08-19 Item 7.01 filing that his August lots sit 1–3 days before) can't be scored as material;
  - the rule score loses its 40-point event part;
  - no abnormal return can be computed.
- **Second reason (by design):** the plan footnote marks almost every lot as a 10b5-1 trade. The ML score sees about 180 similar mid-sized lots and rates them as ordinary (mean 7).
- **Why this case matters:** it is the scheme the 2023 rule targets. Per the public charges, Peizer started selling right after adopting a plan with no cooling-off period, and our data shows plan-flagged sales starting the day after the first unflagged lots.
- **Lessons for the system:**
  1. Price coverage for delisted and OTC names is a real blind spot.
  2. A 10b5-1 flag should not lower suspicion when the plan began trading within days of adoption. The footnotes often give the adoption date, so a "plan age" feature is possible.

## Comtech / Ken Peterman (around March 2024)

- **Comtech insiders, October 2023 – April 2024:** no open-market trades in our data, by Peterman or anyone else.
- **His trades:**
  - His Comtech Form 4s run from 2022-05-16 to 2023-09-13.
  - The only open-market trades are two 2023 **purchases** (16 lots, above). His other non-derivative Comtech rows are 2 conversions (M) and 2 tax withholdings (F), July–September 2023.
  - A "Peterman Ken Allen" also sold Viasat stock in 2015–2020, outside the case window.
- **Comtech 8-Ks around March 2024 (all material):**

| 8-K date | Items | ar_5 |
|---|---|---:|
| 2023-12-07 | 2.02 | −38.5% |
| 2024-03-13 | 5.02 | −41.0% |
| 2024-03-15 | 5.02 | −31.0% |
| 2024-03-18 | 2.02 | −31.6% |
| 2024-04-01 | 5.02 | −18.7% |

**Verdict.** There is **nothing for InsiderWatch to detect** here: Peterman made no open-market trades on Form 4 anywhere near March 2024. The large negative 8-Ks in December 2023 and March 2024 had no insider P/S trades in front of them.
- **His purchases don't look informed:** they were small to mid-sized, scored low (rule 15–28, ML ≤ 71), and weren't followed by a material 8-K in the right direction.
- **So the case isn't about Form 4 trades.** Whatever the matter concerns (we don't have its details in this project), it doesn't show up in Form 4 open-market trades. The 5.02 executive-change filings in March 2024 are the only related signal in our data.

## DWAC / Bruce Garelick

- **Filings:** Garelick appears once, on a **Form 3** filed 2021-09-02 when he became a DWAC director. It has no transaction rows, and **he never filed a Form 4** in any 2015–2025 SEC data set.
- **Other DWAC insiders, June 2021 – June 2022:** the only P/S trade is the sponsor's purchase on 2021-09-08 ($11.3M, reported by both ARC Global Investments II and Patrick Orlando). Its timing matches DWAC's IPO 8-K of 2021-09-09 (Item 3.02, unregistered sales), so it is most likely the IPO private placement.
- **The merger 8-K:** the DWAC 8-K on **2021-10-21** (Item 7.01, the merger announcement) has an ar_5 of **+629%**, the textbook material event.

**Verdict.** **Not detectable with Form 4 data.** Garelick was a Section 16 insider, so he filed a Form 3, but he reported no transactions.
- **Why:** trades made ahead of a deal announcement in another person's name, or in a way never reported on Form 4, never enter the SEC insider data sets this project uses. It's a coverage limit of Form 4 data, not a model miss.
- **What could catch it:** unusual-volume or options-market signals before the 2021-10-21 8-K, which is outside InsiderWatch's data.

## Takeaways

- **1 of 3 cases is in our data, and we would not have flagged it.**
  - **Peizer:** found completely, but a missing price series removed the event score, and the 10b5-1 flag worked in his favor.
  - **Peterman:** has no trades in the case window.
  - **Garelick:** never reported any trades.
- **Improvements suggested by these cases:**
  1. Fill price gaps for delisted and OTC tickers, e.g. from another price source.
  2. Treat 10b5-1 plans that start trading within days of adoption (from the footnote adoption date) as suspicious instead of reassuring.
  3. Use a score fallback when materiality is unknown, rather than treating it as "not material".
