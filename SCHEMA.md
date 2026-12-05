# InsiderWatch schema

Tables are Parquet under `/user/va2652_nyu_edu/insider/shared/` (teammates have read/write access there):

| Layer | Table | Built by |
|---|---|---|
| silver | `silver_prices`, `silver_trades` | `jobs/ingest_clean.py` (prices first; trades read them) |
| silver | `silver_events` | `jobs/build_events.py` |
| gold | `event_returns`, `trade_returns` | `jobs/returns.py` |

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

Path: `mr_input/`. Tab-separated text with no header, built by `jobs/export_mr_input.py`. One line per distinct (`owner_cik`, `year`, `month`) of `trans_date`, for 2021–2025.

## routine

Path: `routine/part-*`. Tab-separated text with no header, built by `jobs/mr/` (Hadoop Streaming).

| Column | Meaning |
|---|---|
| `owner_cik` | Insider |
| `year` | Year Y the insider traded |
| `label` | `insufficient_history` if Y−3 < 2021 or there are no trades in any one of Y−1, Y−2 and Y−3; otherwise `routine` if some calendar month is common to all three, else `opportunistic` |
| `months` | The calendar months common to Y−1, Y−2 and Y−3 (comma-separated), or `-` |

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
