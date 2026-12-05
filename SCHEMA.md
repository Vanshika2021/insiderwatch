# InsiderWatch schema

Silver tables are Parquet under `/user/va2652_nyu_edu/insider/shared/silver/` (teammates have read/write access there). Both are built by `jobs/ingest_clean.py`.

## silver_trades

Path: `silver/silver_trades/`, partitioned by `quarter` (e.g. `quarter=2025q4`).

Grain: one row per Form 4 non-derivative open-market purchase (`P`) or sale (`S`), meaning one `NONDERIV_TRANS` row. Key: (`accession_number`, `trans_sk`).

Sources: `raw/form345/<quarter>/` `SUBMISSION`, `REPORTINGOWNER` and `NONDERIV_TRANS`, joined on `ACCESSION_NUMBER`, plus `raw/tickers/company_tickers.json`.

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
| `issuer_symbol` | string | `ISSUERTRADINGSYMBOL`, trimmed and uppercased, as filed |
| `ticker` | string | SEC primary ticker for `issuer_cik`; falls back to `issuer_symbol` unless that is blank, `NONE`, `N/A`, `NA` or `-` |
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
| `shares_owned_after` | double | `SHRS_OWND_FOLWNG_TRANS` |
| `direct_indirect` | string | `D` or `I` |
| `aff_10b5_1` | boolean | `AFF10B5ONE = '1'` (filer checked the Rule 10b5-1 plan box) |
| `quarter` | string | Partition column: the source data-set quarter |

Rules:
- **Form 4 only:** `DOCUMENT_TYPE` must be `4` or `4/A`. Forms 3 and 5 are excluded.
- **Codes P and S only.**
- **Rows dropped:** a row is dropped if `shares` or `price` is null. Rows with price `0` are kept.
- **Latest amendment:** the SEC data set doesn't link a 4/A to the accession number it amends. Filings are grouped by (`issuer_cik`, `owner_cik`, `period_of_report`). In a group that contains a 4/A, only the latest filing is kept (latest `filing_date`, ties broken by the highest accession number). In a group with no 4/A, every filing is kept, because one owner can file several original Form 4s for the same period. Amendments are matched only within the quarters read in one run.
- **Joint filings:** one row per trade, not one per owner, so dollar volume isn't double-counted.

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
