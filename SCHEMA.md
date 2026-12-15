# InsiderWatch schema

Tables are Parquet under `/user/va2652_nyu_edu/insider/shared/` (teammates have read/write access there):

| Layer | Table | Built by |
|---|---|---|
| silver | `silver_prices`, `silver_trades` | `jobs/ingest_clean.py` (prices first; trades read them) |
| silver | `silver_events` | `jobs/build_events.py` |
| gold | `event_returns`, `trade_returns` | `jobs/returns.py` |
| gold | `alerts`, `alerts_by_filing` | `jobs/alerts.py` (YARN; needs `~/iw_pylibs.zip`) |

There are two copies of the tables, with the same layout:
- **`shared/`:** the 2021q1–2025q4 development run. Routine labels use `MIN_YEAR` = 2021.
- **`shared/full/`:** the 2015q1–2025q4 run from `scripts/run_full.sh` (`IW_RUN=full`). Routine labels use `MIN_YEAR` = 2015, so 2018–2025 can be labeled.

`silver_prices` and `silver_events` are identical in both, because they already cover 2015–2025.

CIK-to-ticker mapping (`jobs/tickers.py`) is shared: each CIK gets a list of candidate tickers, and the first candidate (in the order given per table) that has rows in `silver_prices` wins. If no candidate has prices, the first candidate is kept.

## silver_trades

Path: `silver/silver_trades/`, partitioned by `quarter` (e.g. `quarter=2025q4`).

Grain: one row per Form 4 non-derivative open-market purchase (`P`) or sale (`S`), meaning one `NONDERIV_TRANS` row. Key: (`accession_number`, `trans_sk`).

Sources: `raw/form345/<quarter>/` `SUBMISSION`, `REPORTINGOWNER` and `NONDERIV_TRANS`, joined on `ACCESSION_NUMBER`, plus `raw/tickers/company_tickers.json` and `silver_prices`.

| Column | Type | Source / rule |
|---|---|---|
| `accession_number` | string | `ACCESSION_NUMBER` |
| `trans_sk` | long | `NONDERIV_TRANS_SK` |
| `filing_date` | date | `SUBMISSION.FILING_DATE` (`dd-MMM-yyyy`) |
| `period_of_report` | date | `SUBMISSION.PERIOD_OF_REPORT` |
| `trans_date` | date | `NONDERIV_TRANS.TRANS_DATE` |
| `document_type` | string | `4` or `4/A` |
| `is_amendment` | boolean | `document_type = '4/A'` |
| `issuer_cik` | long | `ISSUERCIK` |
| `issuer_name` | string | `ISSUERNAME` |
| `issuer_symbol` | string | `ISSUERTRADINGSYMBOL`, trimmed and uppercased; null if blank, `NONE`, `N/A`, `NA` or `-` |
| `ticker` | string | Per `issuer_cik`, candidates in order: SEC-map tickers (SEC's order), then every `issuer_symbol` the issuer filed with (most used first). The first with prices wins |
| `ticker_source` | string | `sec_map` or `issuer_symbol`: where `ticker` came from |
| `owner_cik` | long | Lowest `RPTOWNERCIK` on the filing |
| `owner_name`, `owner_title` | string | That owner's `RPTOWNERNAME`, `RPTOWNER_TITLE` |
| `is_officer`, `is_director`, `is_ten_pct_owner`, `is_other` | boolean | `RPTOWNER_RELATIONSHIP` contains `Officer` / `Director` / `TenPercentOwner` / `Other`, OR'd across all owners on the filing |
| `owner_role` | string | First true of: `officer`, `director`, `10% owner`, else `other` |
| `n_reporting_owners` | long | Owners on the filing (>1 means a joint filing) |
| `security_title` | string | `SECURITY_TITLE` |
| `trans_code` | string | `P` or `S` |
| `acquired_disposed` | string | `A` or `D` |
| `shares` | double | `TRANS_SHARES` |
| `price` | double | `TRANS_PRICEPERSHARE` |
| `value` | double | `shares * price` |
| `close_on_trans_date` | double | `silver_prices.close` for `ticker` on `trans_date` (split-adjusted) |
| `price_vs_close` | double | `price / close_on_trans_date - 1` |
| `split_factor` | double | When the price is more than 50% off the close: the split factor k (2 … 100, or 1/k for reverse splits) with `price / close` within 10% of k |
| `price_flag` | string | First that applies: `value_outlier` (`value` > $1B); `no_close` (no close on `trans_date`); `split_adjusted` (`split_factor` set); `price_outlier` (`price` more than 50% away from the close); `ok` |
| `shares_owned_after` | double | `SHRS_OWND_FOLWNG_TRANS` |
| `direct_indirect` | string | `D` or `I` |
| `aff_10b5_1` | boolean | `AFF10B5ONE = '1'` (filer checked the Rule 10b5-1 plan box); null before 2023q1, when SEC added the column |
| `quarter` | string | Partition column: the source data-set quarter |

Rules:
- **Form 4 only:** `DOCUMENT_TYPE` must be `4` or `4/A`. Forms 3 and 5 are excluded.
- **Codes P and S only.**
- **Rows dropped:** a row is dropped if `shares` or `price` is null. Rows with price `0` are kept.
- **Latest amendment:** the SEC data set doesn't link a 4/A to the accession number it amends. Filings are grouped by (`issuer_cik`, `owner_cik`, `period_of_report`). In a group that contains a 4/A, only the latest filing is kept (latest `filing_date`, ties broken by the highest accession number). In a group with no 4/A, every filing is kept, because one owner can file several original Form 4s for the same period. Amendments are matched only within the quarters read in one run.
- **Joint filings:** one row per trade, not one per owner, so dollar volume isn't double-counted.
- **Per-quarter reads:** each quarter's TSVs are read separately and combined by column name, because SUBMISSION gained a column in 2023q1.
- **Typo dates:** dates such as year 0025 are kept as parsed (written with `datetimeRebaseModeInWrite=CORRECTED`). Readers should set `spark.sql.parquet.datetimeRebaseModeInRead=CORRECTED`.
- **Flags, not filters:** `value_outlier` and `price_outlier` rows are kept. `trade_returns` excludes them.
- **`split_adjusted` trades are fine.** Stooq closes are split-adjusted, so a trade made before a split shows up off by the split factor (e.g. GOOGL before its 20-for-1 split). The trade price itself is correct.

## mr_input

Path: `mr_input/`. Tab-separated text with no header, built by `jobs/export_mr_input.py`. One line per distinct (`owner_cik`, `year`, `month`) of `trans_date`, for `MIN_YEAR`–2025.

## routine

Path: `routine/part-*`. Tab-separated text with no header, built by `jobs/mr/` (Hadoop Streaming).

| Column | Meaning |
|---|---|
| `owner_cik` | Insider |
| `year` | Year Y the insider traded |
| `label` | `insufficient_history` if Y−3 < `MIN_YEAR` (2021 in `shared/`, 2015 in `shared/full/`) or there are no trades in any one of Y−1, Y−2 and Y−3; otherwise `routine` if some calendar month is common to all three, else `opportunistic` |
| `months` | The calendar months common to Y−1, Y−2 and Y−3 (comma-separated), or `-` |

## routine_ps (per trade type)

Path: `routine_ps/part-*`. Built from `mr_input_ps/` (`jobs/export_mr_input.py --by-code`) by the same mapper and reducer. Only `shared/full/` has it so far.

It has the same columns as `routine`, but the first column is `<owner_cik>_<trans_code>` (e.g. `320193_P`). Purchases and sales are therefore labeled separately (`label_p`, `label_s`), each needing that trade type in all of Y−1, Y−2 and Y−3.

## silver_prices

Path: `silver/silver_prices/`, partitioned by `year`.

Grain: one row per (`ticker`, `date`). Source: `raw/stooq/stooq_us_daily.csv`.

| Column | Type | Source / rule |
|---|---|---|
| `ticker` | string | Stooq `<TICKER>`, with `.US` stripped and uppercased (`AAPL.US` becomes `AAPL`) |
| `date` | date | `<DATE>` (`yyyyMMdd`) |
| `close` | double | `<CLOSE>`; rows with a null close are dropped |
| `volume` | double | `<VOL>`, kept as double because Stooq volumes are split-adjusted and can be fractional |
| `year` | int | Partition column: `year(date)`, 2015–2025 |

Rows are deduplicated on (`ticker`, `date`).

## silver_events

Path: `silver/silver_events/`, partitioned by `year` (of `filing_date`). Built by `jobs/build_events.py`.

Grain: one row per 8-K or 8-K/A filing per filer CIK, as listed in `raw/form_idx/` (2015–2025). Key: (`cik`, `accession_number`).

| Column | Type | Source / rule |
|---|---|---|
| `cik` | long | form_idx CIK |
| `company` | string | form_idx company name |
| `form` | string | `8-K` or `8-K/A` |
| `filing_date` | date | form_idx Date Filed |
| `accession_number` | string | From the form_idx file name, e.g. `0001437749-24-000106` |
| `items` | string | 8-K item codes from `raw/submissions`, e.g. `2.02,9.01`; null if not found |
| `item_codes` | array<string> | `items` split on `,` |
| `ticker` | string | Per `cik`, candidates in order: SEC-map tickers, then the `tickers` list in the company's submissions file. The first with prices wins |
| `ticker_source` | string | `sec_map` or `submissions` |
| `has_prices` | boolean | `ticker` has rows in `silver_prices` |
| `year` | int | Partition column |

Item codes are matched on (`cik`, `accession_number`). In `submissions.jsonl`, main lines keep filings under `filings.recent`. Overflow lines (`CIK##########-submissions-001.json`) keep them at the top level and have no `cik`, so the CIK is taken from `_file`.

## Gold: returns

Path: `gold/<table>/`. Built by `jobs/returns.py`.

How returns are measured:
- **Trading calendar:** SPY's trading days in `silver_prices`.
- **Day 0:** the event date, or the next trading day if the event fell on a non-trading day.
- **Returns:** `ret_k = close[day k] / close[base] - 1`, with `spy_ret_k` computed the same way for SPY, and abnormal return `ar_k = ret_k - spy_ret_k`. This is market-adjusted; no beta is estimated.
- **Missing closes:** a return is null if any close it needs is missing. Nothing is carried forward.

### event_returns

Partitioned by `year`. One row per `silver_events` row with `has_prices`.

- **Base:** the close on day −1, so windows are [0, +1], [0, +5] and [0, +20] and include the filing-day reaction.
- **Columns:** `cik`, `company`, `ticker`, `form`, `filing_date`, `day0_date`, `accession_number`, `items`, `item_codes`, `ret_k`, `spy_ret_k` and `ar_k` for k = 1, 5, 20, then `material`, `material_cutoff` and `year`.
- **`material`:** `|ar_5| >= material_cutoff`, where the cutoff is the 90th percentile of `|ar_5|` over all events. Null if `ar_5` is null.

### trade_returns

Partitioned by `quarter`. One row per `silver_trades` row with a `ticker` and a `price_flag` other than `price_outlier` or `value_outlier`.

- **Base:** the close on day 0 (the trade day), so windows are (0, +5], (0, +20] and (0, +60] and measure what happens after the trade.
- **Columns:** `accession_number`, `trans_sk`, `ticker`, `issuer_cik`, `issuer_name`, `owner_cik`, `owner_name`, `owner_role`, `trans_code`, `trans_date`, `day0_date`, `shares`, `price`, `value`, `price_flag`, `aff_10b5_1`, then `ret_k`, `spy_ret_k` and `ar_k` for k = 5, 20, 60, then `quarter`.
- **Extra benchmarks** (k = 20, 60), added in Phase 5b:
  - `ew_ret_k` and `ar_ew_k = ret_k − ew_ret_k`: versus an equal-weighted market index. Each day it is the mean daily return of all `silver_prices` tickers with a previous close of at least $1 and |daily return| ≤ 50%, chained into an index.
  - `alpha`, `beta` and `mm_n`: an OLS of the stock's daily returns on SPY's over trading days −250 to −30 before day 0. Null if fewer than 120 days.
  - `ar_mm_k = ret_k − (alpha·k + beta·spy_ret_k)`: a market-model abnormal return. Because it extrapolates the pre-trade alpha, it's biased downward after run-ups.

## Gold: alerts

Path: `gold/alerts/`, partitioned by `quarter`. Built by `jobs/alerts.py`.

Grain: one row per `trade_returns` row, i.e. every trade except those flagged `price_outlier` or `value_outlier`. Every row has both scores.

### Linking a trade to an 8-K

- **Which 8-Ks:** the same issuer's (`issuer_cik` = event `cik`) 8-K and 8-K/A filings, filed 1–30 trading days after `trans_date`.
- **How days are counted:** both dates are mapped to day 0 on SPY's calendar (the next trading day if the date isn't one). `days_to_event` = event day 0 − trade day 0.
- **Which 8-K is kept:** the nearest material one if any, otherwise the nearest. Ties go to the lower accession number.
- **8-Ks without prices** can still be linked; their `event_ar_5` and `event_material` are null.
- **Trades with no 8-K in the window** have null event columns, and `direction_match` is false.

### Columns

| Column | Type | Rule |
|---|---|---|
| `accession_number`, `trans_sk` | string, long | Trade key (from `trade_returns`) |
| `ticker`, `issuer_cik`, `issuer_name`, `owner_cik`, `owner_name`, `owner_role`, `trans_code`, `trans_date`, `day0_date`, `shares`, `price`, `value`, `price_flag`, `aff_10b5_1` | | From `trade_returns` |
| `insider_median_value` | double | **Point-in-time:** median `value` of this `owner_cik`'s `trade_returns` trades dated strictly before `trans_date`; null if there are none |
| `value_vs_median` | double | `value / insider_median_value`; null when there's no prior history (treated as neutral) |
| `label` | string | `routine/` label on (`owner_cik`, year of `trans_date`); missing → `insufficient_history` |
| `ar_5`, `ar_20`, `ar_60` | double | Trade abnormal returns, **winsorized** at the 1st/99th percentile |
| `days_to_event` | int | Trading days from trade to linked 8-K (1–30), or null |
| `event_accession`, `event_form`, `event_filing_date`, `event_items` | | The linked 8-K |
| `event_ar_5` | double | The 8-K's `ar_5` from `event_returns`, **winsorized** at the 1st/99th percentile (over linked trades) |
| `event_material` | boolean | The 8-K's `material` from `event_returns` (raw cutoff 16.6%) |
| `direction_match` | boolean | `(P and event_ar_5 > 0) or (S and event_ar_5 < 0)`; false when there's no linked 8-K or no `event_ar_5` |
| `rs_event`, `rs_proximity`, `rs_size`, `rs_role`, `rs_history`, `rs_10b5_1` | double | `rule_score` parts (below) |
| `rule_score` | double | Sum of the parts, clamped to 0–100 |
| `ml_anomaly` | double | Isolation Forest anomaly score, `-score_samples`; higher = more unusual. Null when `value` < $10,000 |
| `ml_score` | double | `100 * percent_rank(ml_anomaly)` among scored trades, 0–100. Null when `value` < $10,000 |
| `strong_alert` | boolean | `rule_score >= 70 AND ml_score >= 95` (false when `ml_score` is null) |
| `quarter` | string | Partition column |

### rule_score weights

| Part | Points | Rule |
|---|---:|---|
| `rs_event` | **40** | Linked 8-K is material and `direction_match` |
| | 10 | Linked 8-K is material, opposite direction |
| | 0 | Otherwise |
| `rs_proximity` | 0–15 | `15 * (31 - days_to_event) / 30`: 15 at day 1, 0.5 at day 30, 0 with no linked 8-K |
| `rs_size` | 0–15 | `15 * clip(log2(value_vs_median) / 4, 0, 1)`: 0 at or below the insider's prior median, 15 at 16× or more. 0 (neutral) with no prior trades |
| `rs_role` | 0–15 | officer 15, director 10, 10% owner 5, other 0 |
| `rs_history` | −10 to +15 | opportunistic +15, insufficient_history 0, routine −10 |
| `rs_10b5_1` | −15 or 0 | −15 if `aff_10b5_1` (filer checked the 10b5-1 plan box); 0 if false or null (before 2023) |

The positive parts add up to 100. The total is clamped to 0–100.

### ml_score

- **Model:** scikit-learn `IsolationForest(n_estimators=200, max_samples=256, random_state=42)`.
- **Training data:** a random sample of 100,000 trades with `value` ≥ $10,000, fit on the driver. Trades under $10,000 are neither trained on nor scored.
- **Scoring:** the fitted model is broadcast to the workers, which score every row in a pandas UDF.

Features:

| Feature | Definition |
|---|---|
| `log_value` | `log10(value + 1)` |
| `log_value_vs_median` | `log2(max(1, value_vs_median))`, one-sided so only above-usual size counts; 0 with no prior history |
| `days_to_event_f` | `days_to_event`, or 31 if no linked 8-K |
| `event_abs_ar_5` | `abs(event_ar_5)`, or 0 |
| `material_f`, `direction_match_f` | 0/1 |
| `is_officer_f`, `is_director_f`, `is_ten_pct_f` | One-hot `owner_role` (other = all 0) |
| `is_purchase` | 1 for P, 0 for S |
| `is_opportunistic`, `is_routine` | One-hot `label` (insufficient_history = both 0) |
| `aff_10b5_1_f` | 0/1 (null → 0) |

The cluster has no scikit-learn, pandas or pyarrow. `jobs/alerts.py` uses them from `~/iw_pylibs` on the driver, and from `~/iw_pylibs.zip`, shipped with `--archives`, on the executors (see README).

## Gold: alerts_by_filing

Path: `gold/alerts_by_filing/`, partitioned by `quarter`. Built by `jobs/alerts.py` from `gold/alerts`.

Grain: one row per (`owner_cik`, `issuer_cik`, `accession_number`), i.e. one Form 4 filing per insider. A filing with several lots becomes one row.

| Column | Rule |
|---|---|
| `owner_cik`, `issuer_cik`, `accession_number` | Key |
| `owner_name`, `owner_role`, `issuer_name`, `ticker`, `label`, `quarter` | From the filing's lots (first) |
| `trans_codes` | Distinct `trans_code` values, e.g. `P`, `S` or `P,S` |
| `first_trans_date`, `last_trans_date` | Earliest and latest `trans_date` of the lots |
| `n_trades`, `total_shares`, `total_value` | Count and sums over the lots |
| `any_aff_10b5_1` | Any lot has `aff_10b5_1` |
| `max_rule_score`, `max_ml_score` | Highest score of any lot (`max_ml_score` null if no lot was scored) |
| `strong_alert` | Any lot is a `strong_alert` |
| `event_accession`, `event_form`, `event_filing_date`, `event_items`, `event_ar_5`, `event_material`, `days_to_event`, `direction_match` | The linked 8-K of the lot with the highest `rule_score` |

## Gold: plan_flags (Phase 5d)

Path: `shared/full/gold/plan_flags`. Built by `jobs/analysis/plan_flags.py`. One row per `silver_trades` trade. It gives a 10b5-1 plan flag that covers years before the 2023 Form 4 checkbox existed.

| Column | Type | Rule |
|---|---|---|
| `accession_number`, `trans_sk`, `trans_code`, `trans_date`, `aff_10b5_1` | | From `silver_trades` |
| `fn_plan` | boolean | A footnote referenced by this trade's `*_FN` columns in `NONDERIV_TRANS` mentions Rule 10b5-1 (regex `10b5-1` and spelling variants) without a negation ("not … 10b5", "other than … 10b5") |
| `fn_not` | boolean | A referenced footnote mentions 10b5-1 with a negation |
| `remarks_plan` | boolean | The filing's SUBMISSION `REMARKS` mention 10b5-1 without a negation |
| `plan_text` | boolean | `fn_plan OR remarks_plan` |

Against the checkbox (trades from 2023-04-01): `plan_text` finds 89% of ticked boxes. It also flags 36k trades whose box is unticked but whose footnote states a 10b5-1 plan.

## Gold: plan_age (Phase 5e)

Path: `shared/full/gold/plan_age`. Built by `jobs/analysis/plan_age.py`. One row per trade with `plan_flags.plan_text = true` (520,394 trades).

| Column | Type | Rule |
|---|---|---|
| `accession_number`, `trans_sk`, `trans_code`, `trans_date` | | From `plan_flags` |
| `plan_adopt_date` | date | Latest "adopted" or "modified" date in the trade's plan footnotes / REMARKS that is on or before `trans_date`. Formats: `May 10, 2022`, `10 May 2022`, `5/10/2022`, `5/10/22`, `2022-05-10`. A date is classified by the last keyword in the 100 characters before it: adopt / entered / establish / execut / dated / put in place / implement / sign / start / commenc → adopted; amend / modif → modified; terminat / expir / until / through / end → dropped |
| `plan_date_kind` | string | `adopted` or `modified` |
| `plan_age_days` | int | `trans_date − plan_adopt_date` |
| `parse_ok` | boolean | A date was found (268,219 trades, 52%) |
| `only_future_dates` | boolean | Dates were found, but all were after `trans_date` (< 0.1%) |

## Gold: alerts_v2 (Phase 5e)

Path: `shared/full/gold/alerts_v2`, partitioned by `quarter`. Built by `jobs/alerts_v2.py --young-weight 5`. Same rows and columns as `gold/alerts` (which is unchanged), plus:

| Column | Type | Rule |
|---|---|---|
| `plan_text`, `plan_adopt_date`, `plan_date_kind`, `plan_age_days` | | From `plan_flags` / `plan_age` |
| `plan` | boolean | `aff_10b5_1 OR plan_text` |
| `young_plan` | boolean | `plan AND plan_age_days < 90` |
| `materiality_unknown` | boolean | A linked 8-K (`days_to_event` not null) whose `event_material` is null (no prices) |
| `rs_event` | double | v1 value, except `unknown_event_weight` (2.87 = mean `rs_event` of linked trades with known materiality) when `materiality_unknown` |
| `rs_10b5_1` | int | −15 if `aff_10b5_1` and not `young_plan`, else 0 (v1 scope: the checkbox only) |
| `rs_young_plan` | double | `young_plan_weight` (5) if `young_plan`, else 0 |
| `rule_score`, `strong_alert` | | Recomputed with the parts above; `strong_alert` = `rule_score ≥ 70 AND ml_score ≥ 95` |
| `rule_score_v1`, `strong_alert_v1`, `rs_event_v1`, `rs_10b5_1_v1` | | The v1 values |
| `young_plan_weight`, `unknown_event_weight` | double | The weights used (constant columns) |

## Phase 5f tables

All under `shared/full/`, built by `scripts/run_phase5f.sh`. Details are in `runs/phase5f_cases.md`.

| Path | Grain | Notes |
|---|---|---|
| `silver/silver_prices_supplement` | (`ticker`, `date`) | Yahoo closes for tickers that have trades but no Stooq prices. A ticker is kept only if ≥ 60% of ≥ 3 of its Form 4 trade dates match the close within 10% (or a split factor). Rows are limited to 400 days before / 120 days after the issuer's trades. Columns `ticker, date, close, volume, source, issuer_cik, year` |
| `gold/event_returns_supplement` | 8-K | Same columns as `event_returns`, for those issuers' 8-Ks that had none. `material` uses the existing all-years cutoff |
| `gold/trade_returns_supplement` | trade | `ret_k`, `spy_ret_k`, `ar_k` (k = 5, 20, 60) for their no-price trades |
| `gold/alerts_5f` | trade | `alerts_v2` with the supplemented issuers re-linked and rescored. `price_fix` marks changed rows; v2 values kept as `*_v2`. `ml_score` is unchanged |
| `gold/campaign_alerts` | campaign (insider × issuer × P/S, a gap of ≥ 30 days starts a new one) | Totals, `pct_holdings`, plan fields, rule parts, `camp_rule_score`, `camp_ml_score`, `camp_strong`, `review_young_plan` (a plan lot ≤ 30 days after adoption AND total above the 95th percentile). Partitioned by `year` of `start_date` |
| `gold/campaign_lots` | trade | `accession_number, trans_sk, campaign_id` |

## Gold: phase6 (Phase 6)

Path: `shared/full/gold/phase6/`. Built by `jobs/analysis/phase6_model.py`. One row per trade in `alerts_v2` with a close on its trade date and a `trans_date` in 2015–2025.

| Table | Contents |
|---|---|
| `features` (partitioned by `split`) | Trade keys, `split` (train 2015–2021 / val 2022 / test 2023–2025), `purged`, `label`, `label_any`, `label_unknown`, `label_orig`, the baseline scores and the 27 trade-time features listed in `runs/phase6.md` |
| `predictions` (partitioned by `split`) | Trade keys, `split`, `purged`, `label`, `label_orig`, `p_lr`, `p_gbt`, `rule_score_v1`, `rule_score`, `ml_score`, `rule_tradetime` |
| `models/lr`, `models/gbt` | Spark ML `LogisticRegressionModel` and `GBTClassificationModel` (load with `.load(path)`) |

Columns:

| Column | Rule |
|---|---|
| `label` | 1 if the issuer's nearest material 8-K 1–30 trading days after the trade (else nearest 8-K; ties go to the lower accession) has \|ar_5\| ≥ the **train-years cutoff** (2015–2021 p90, 14.13%) and moves the trade's way |
| `label_any` | 1 if *any* 8-K in the window is material in the trade's direction |
| `label_unknown` | 1 if the window has 8-Ks but none is priced (label counted as 0) |
| `label_orig` | `event_material AND direction_match` from `alerts` (all-years cutoff 16.58%) |
| `purged` | The 30-day label window ends outside the trade's split (or past the data). Not used for training or metrics |
| `rule_tradetime` | `rs_size + rs_role + rs_history + rs_10b5_1` (v1): the trade-time parts of `rule_score` |


## Gold: summary_counts (Phase 9)

Path: `shared/full/gold/summary_counts`. Built by `jobs/analysis/summary_counts.py` from `gold/alerts_v2`. One row per (`dim`, `key`).

| Column | Rule |
|---|---|
| `dim` | `total`, `company`, `year`, `event_type`, `owner_role` or `trans_code` |
| `key` | The value: `all`; `<latest ticker> · <latest name> · <issuer_cik>`; year of `trans_date`; the linked 8-K's type (2.02 earnings / 1.01 agreement / 5.02 exec change / other / no 8-K within 30 days); role; P or S |
| `n_trades`, `n_filings`, `value_usd` | Trades, distinct (owner, accession) filings, total $ |
| `n_strong`, `n_strong_filings`, `strong_per_1k` | `strong_alert` (v2) trades, their filings, strong per 1,000 trades |
| `n_proposal_flag`, `n_proposal_filings` | The proposal's flag: `event_material AND direction_match AND label = 'opportunistic'` |

## Gold: iceberg_test (Phase 9)

Path: `shared/full/gold/iceberg_test`, an Apache Iceberg 1.6.1 Hadoop-catalog warehouse (`iw.gold.alerts_v2`, `iw.gold.trade_returns`), written by `jobs/analysis/iceberg_test.py` for the Iceberg vs Parquet comparison. Same rows as the Parquet tables, partitioned by `quarter`. Not read by the pipeline. To read it, start Spark with `--packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1` and the catalog settings in that script.
