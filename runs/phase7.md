# Phase 7 run: full 2015q1–2025q4 on YARN

Run on 2026-12-05/06 with `scripts/run_full.sh`. It sets `IW_RUN=full`, so every output went to `/user/va2652_nyu_edu/insider/shared/full/`. The 2021–2025 outputs in `insider/shared/` were not touched (`shared/full/` did not exist before the run). Every Spark job ran on YARN (client mode, 4 executors × 4g, 2 cores, 128 shuffle partitions). The MapReduce step ran on YARN through Hadoop Streaming with 8 reducers.

## Steps, row counts and runtimes

| Step | Job | Output | Rows | Size | Runtime |
|---:|---|---|---:|---:|---:|
| 0 | `hdfs dfs -cp` | `full/silver/silver_prices`, `full/silver/silver_events` (already 2015–2025, so copied rather than rebuilt) | 17,296,637 / 799,577 | 260.5 MB / 16.6 MB | 3m 08s |
| 1 | `ingest_clean.py --tables trades`, 44 quarters | `full/silver/silver_trades` | **1,249,337** | 159.2 MB | 7m 56s |
| 2 | `export_mr_input.py --start 2015` | `full/mr_input` | 435,372 lines (74,837 insiders) | 6.3 MB | 3m 02s |
| 3 | Hadoop Streaming, `MIN_YEAR=2015` (`job_1788279331828_14399`) | `full/routine` | 210,408 labels | 7.0 MB | 0m 47s |
| 4 | `checks/routine_summary.py` | Spark SQL recheck of the labels | 0 mismatches | – | 1m 16s |
| 5 | `returns.py --tables events` | `full/gold/event_returns` | 430,401 | 52.8 MB | 4m 45s |
| 6 | `returns.py --tables trades` | `full/gold/trade_returns` | **1,209,950** | 141.1 MB | 6m 21s |
| 7 | `alerts.py` | `full/gold/alerts`, `full/gold/alerts_by_filing` | **1,209,950** / 574,321 | 100.9 MB / 48.2 MB | 5m 15s |
| 8 | `checks/alerts_summary.py` | Summary below | – | – | 3m 15s |
| | **Total** | | | 779 MB | **35m 49s** |

Notes on the counts:
- **MapReduce counters:** 435,372 map inputs and 435,372 map outputs, with 0 malformed lines. Reduce groups were 74,837, one per insider.
- **Consistency with the 2021–2025 run:** the 2021q1–2025q4 partitions of `full/silver/silver_trades` match `shared/silver/silver_trades` exactly. Both have 574,040 trades, and an anti-join on (`accession_number`, `trans_sk`) finds 0 rows in either direction.

### silver_trades by year (source data-set quarter)

| Year | Trades |
|---|---:|
| 2015 | 118,183 |
| 2016 | 102,165 |
| 2017 | 103,468 |
| 2018 | 118,355 |
| 2019 | 111,341 |
| 2020 | 121,785 |
| 2021 | 157,579 |
| 2022 | 104,331 |
| 2023 | 94,939 |
| 2024 | 112,913 |
| 2025 | 104,278 |

| trans_code | 10% owner | director | officer | other |
|---|---:|---:|---:|---:|
| P | 58,090 | 121,558 | 127,536 | 33,186 |
| S | 82,741 | 199,206 | 616,528 | 10,492 |

| Check | Rows |
|---|---:|
| null `ticker` | 6,222 |
| null `trans_date` | 0 |
| `price == 0` | 4,862 |
| `trans_date` before 2000 | 19 |

| `price_flag` | Trades |
|---|---:|
| ok | 764,816 |
| split_adjusted | 123,724 |
| no_close | 327,438 |
| price_outlier | 32,561 |
| value_outlier | 798 |

`ticker_source`: sec_map 942,758, issuer_symbol 300,357, null 6,222.

## Routine labels per year (MIN_YEAR = 2015)

| Year | routine | opportunistic | insufficient_history | Total |
|---|---:|---:|---:|---:|
| 2015 | 0 | 0 | 21,858 | 21,858 |
| 2016 | 0 | 0 | 19,962 | 19,962 |
| 2017 | 0 | 0 | 20,056 | 20,056 |
| 2018 | 1,711 | 2,955 | 14,746 | 19,412 |
| 2019 | 1,605 | 2,832 | 14,120 | 18,557 |
| 2020 | 1,679 | 2,733 | 15,468 | 19,880 |
| 2021 | 1,669 | 2,765 | 16,315 | 20,749 |
| 2022 | 1,649 | 2,328 | 13,655 | 17,632 |
| 2023 | 1,649 | 2,299 | 13,837 | 17,785 |
| 2024 | 1,756 | 2,294 | 13,699 | 17,749 |
| 2025 | 1,795 | 2,147 | 12,826 | 16,768 |
| **All** | **13,513** | **20,353** | **176,542** | **210,408** |

How these compare with the 2021–2025 run:
- **2024 and 2025 are identical**, as expected: those labels only need 2021 onwards.
- **2021–2023 can now be labeled.** In the 2021–2025 run they were `insufficient_history` by definition.
- **The split is stable across years:** 36–45% of labelable insider-years are routine.

## event_returns and trade_returns

`event_returns` holds the same 430,401 events as before. The materiality cutoff is |ar_5| ≥ **0.1658** (0.1659 in the local run), giving 40,821 material events (40,802 before). `percentile_approx` gives slightly different answers with a different number of partitions (128 on YARN vs 64 locally). The difference is in the fourth decimal and affects 19 events.

| | n | mean | sd | p1 | p5 | p25 | median | p75 | p95 | p99 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| event ar_1 | 408,360 | +0.10% | 13.4% | −25.2% | −11.8% | −2.8% | −0.15% | +2.4% | +11.5% | +27.8% |
| event ar_5 | 407,823 | −0.01% | 17.9% | −33.2% | −16.9% | −4.6% | −0.39% | +3.5% | +16.2% | +39.9% |
| event ar_20 | 405,237 | −0.25% | 25.5% | −49.4% | −27.5% | −8.2% | −1.12% | +5.6% | +25.9% | +67.7% |
| trade ar_5 | 888,286 | +0.25% | 8.1% | −17.9% | −9.5% | −2.7% | −0.02% | +2.8% | +10.3% | +23.1% |
| trade ar_20 | 881,448 | +0.24% | 14.4% | −33.2% | −18.8% | −5.8% | −0.33% | +5.2% | +20.1% | +43.3% |
| trade ar_60 | 865,710 | +0.17% | 27.3% | −51.0% | −32.7% | −12.4% | −1.73% | +9.3% | +36.2% | +84.1% |

| Code | mean ar_5 | mean ar_20 | mean ar_60 | median ar_5 | median ar_20 | median ar_60 |
|---|---:|---:|---:|---:|---:|---:|
| P | +1.80% | +2.16% | +2.44% | +0.89% | +0.89% | −0.70% |
| S | −0.18% | −0.30% | −0.48% | −0.23% | −0.64% | −1.98% |

Over 2015–2025, abnormal returns after purchases are larger, and their 20-day median is clearly positive (+0.89%). After sales they are closer to zero than in 2021–2025 alone (mean ar_60 −0.48% vs −2.91%). Median abnormal returns are less negative overall, which suggests that 2021–2025, when small caps lagged SPY, pulled the earlier numbers down (see `FUTURE_WORK.md`, size-matched benchmark).

## Alerts (same settings as Phase 4)

| Metric | Value |
|---|---:|
| `alerts` rows | 1,209,950 |
| `alerts_by_filing` rows | 574,321 |
| ML-scored trades (`value` ≥ $10,000) | 963,928 |
| No prior trades by the insider (neutral size) | 102,870 |
| Linked to an 8-K 1–30 trading days later | 804,236 (66.5%) |
| Material **and** direction match | 33,519 (2.8%) |
| **strong_alert** | **3,105 trades in 1,855 filings** (0.32% of filings) |

| `label` | Trades |
|---|---:|
| insufficient_history | 885,771 (73.2%) |
| routine | 195,243 (16.1%) |
| opportunistic | 128,936 (10.7%) |

Winsorization bounds:

| Column | Lower | Upper |
|---|---:|---:|
| `ar_5` | −17.93% | +23.17% |
| `ar_20` | −33.17% | +43.33% |
| `ar_60` | −51.04% | +84.02% |
| `event_ar_5` | −29.02% | +38.61% |

### Score distributions

| Score | n | mean | sd | p1 | p5 | p25 | median | p75 | p95 | p99 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `rule_score` | 1,209,950 | 21.2 | 12.6 | 0 | 1.8 | 13.5 | 20.0 | 28.0 | 43.2 | 63.6 |
| `ml_anomaly` (raw) | 963,928 | 0.470 | 0.073 | 0.362 | 0.368 | 0.412 | 0.463 | 0.518 | 0.603 | 0.652 |
| `ml_score` (percentile) | 963,928 | 50.0 | 28.9 | 1 | 5 | 25 | 50 | 75 | 95 | 99 |

`rule_score` histogram:

| Bucket | Trades |
|---|---:|
| 0–9 | 181,048 |
| 10–19 | 424,271 |
| 20–29 | 364,742 |
| 30–39 | 155,475 |
| 40–49 | 49,823 |
| 50–59 | 17,446 |
| 60–69 | 11,831 |
| 70–79 | 4,147 |
| 80–89 | 1,068 |
| 90–99 | 90 |
| 100 | 9 |

Average contribution of each part to `rule_score`:

| Part | Mean | Notes |
|---|---:|---|
| `rs_role` | 12.1 | |
| `rs_proximity` | 6.1 | |
| `rs_size` | 2.6 | |
| `rs_event` | 1.4 | |
| `rs_history` | −0.0 | |
| `rs_10b5_1` | −1.1 | The 10b5-1 checkbox only exists from 2023 |

### Correlation and overlap

| | 2021–2025 run | **Full run** |
|---|---:|---:|
| Correlation of `rule_score` and `ml_score` (ML-scored trades) | 0.17 | **0.19** |
| Overlap of the top-500 lists | 57 (11.4%) | **63 (12.6%)** |
| Top 500 by `rule_score` that are direction-matched material events | 500 (100%) | 500 (100%) |
| Top 500 by `ml_score` that are direction-matched material events | 329 (65.8%) | 320 (64.0%) |
| Top 20 by `ml_score` that are direction-matched material events | 17 (85%) | 8 (40%) |

### Top 20 strong alerts, grouped by filing

From `full/gold/alerts_by_filing` where `strong_alert`, sorted by max `rule_score`, then max `ml_score`, then total value. All 20 are labeled opportunistic. Value is in USD.

| # | Owner | Role | Issuer (ticker) | First date | P/S | Lots | Total value | Event items | Days | Event ar_5 | Max rule | Max ML |
|---:|---|---|---|---|---|---:|---:|---|---:|---:|---:|---:|
| 1 | DUGGAN ROBERT W | officer | Summit Therapeutics (SMMT) | 2021-05-12 | P | 1 | 59,557,426 | 8.01,9.01 | 1 | +35.2% | 100.0 | 100.0 |
| 2 | Zanganeh Mahkam | officer | Summit Therapeutics (SMMT) | 2023-03-08 | P | 2 | 24,703,396 | 2.02,9.01 | 1 | +21.1% | 100.0 | 99.99 |
| 3 | MARSHALL ALLAN | officer | Upexi (UPXI) | 2025-04-17 | P | 1 | 1,500,001 | 7.01,8.01,9.01 | 1 | +38.6% | 100.0 | 99.99 |
| 4 | Liuzza Nicholas Reyland JR | officer | Beeline Holdings (BLNE) | 2025-06-13 | P | 6 | 74,910 | 1.01,3.02,9.01 | 1 | +38.6% | 100.0 | 99.99 |
| 5 | MARSHALL ALLAN | officer | Upexi (UPXI) | 2025-07-11 | P | 1 | 799,998 | 8.01,9.01 | 1 | +38.6% | 100.0 | 99.98 |
| 6 | Altman Peter | officer | BioCardia (BCDA) | 2025-09-19 | P | 1 | 60,000 | 8.01,9.01 | 1 | +20.7% | 100.0 | 99.95 |
| 7 | Clark Moore | officer | PEDEVCO (PED) | 2018-06-28 | S | 1 | 215,175 | 5.03,8.01,9.01 | 1 | −23.5% | 100.0 | 99.68 |
| 8 | Burke Mary Lou | officer | Bright Horizons (BFAM) | 2021-11-01 | S | 3 | 3,896,134 | 2.02,9.01 | 1 | −17.1% | 100.0 | 99.55 |
| 9 | Altman Peter | officer | BioCardia (BCDA) | 2025-06-30 | P | 1 | 50,120 | 3.02,8.01,9.01 | 2 | +19.7% | 99.5 | 99.92 |
| 10 | Pascoe Richard W | officer | Zevra Therapeutics (ZVRA) | 2023-03-09 | P | 1 | 42,000 | 7.01 | 2 | +17.4% | 99.5 | 99.89 |
| 11 | DUGGAN ROBERT W | officer | Summit Therapeutics (SMMT) | 2023-03-06 | P | 1 | 395,314,374 | 2.02,9.01 | 3 | +21.1% | 99.0 | 100.0 |
| 12 | Moran Kyle | officer | Wave Life Sciences (WVE) | 2025-12-08 | S | 6 | 4,104,229 | 1.01,7.01,8.01,9.01 | 3 | −21.6% | 99.0 | 99.13 |
| 13 | Fisher David | officer | Enova International (ENVA) | 2020-01-29 | S | 2 | 667,611 | 2.02,9.01 | 3 | −21.3% | 99.0 | 99.08 |
| 14 | Strobo Robert | officer | Paysign (PAYS) | 2025-08-04 | S | 1 | 188,034 | 2.02,9.01 | 1 | −25.8% | 98.47 | 99.36 |
| 15 | Erickson Gayn | officer | Aehr Test Systems (AEHR) | 2023-03-23 | S | 1 | 2,000,000 | 2.02,9.01 | 5 | −29.0% | 98.0 | 99.72 |
| 16 | Mastrangelo Joe | officer | Eos Energy (EOSE) | 2025-05-16 | S | 1 | 1,854,834 | 5.02,9.01 | 6 | −29.0% | 97.5 | 99.37 |
| 17 | Lee Carter Paul | officer | Overstock.com (NXH) | 2021-02-16 | S | 1 | 545,050 | 2.02,9.01 | 6 | −25.4% | 97.06 | 99.01 |
| 18 | Horn Margaret A | officer | Revolution Medicines (RVMD) | 2023-10-16 | S | 5 | 848,843 | 7.01,8.01,9.01 | 5 | −29.0% | 97.03 | 99.28 |
| 19 | Lehner Edward J. | officer | Ryerson Holding (RYZ) | 2020-04-02 | S | 1 | 136,904 | 8.01,9.01 | 7 | −17.5% | 97.0 | 98.78 |
| 20 | Schreiber Justin | officer | LifeMD (LFMD) | 2021-05-19 | P | 1 | 29,890 | 8.01,9.01 | 8 | +22.5% | 96.5 | 99.90 |

Ten of the 20 strong alerts are from 2018–2023, which the 2021–2025 run either could not label or labeled `insufficient_history`.

### Top 20 by ml_score (summary)

The full-run ML top 20 is dominated by very large trades, which the longer history makes stand out against each insider's prior median:

| Insider | Issuer | Trade |
|---|---|---|
| DUGGAN | Summit Therapeutics | $395M purchase |
| BAKER JULIAN | BeiGene | $306M sale |
| GARCIA II | Carvana | $269M purchase |
| THIEL PETER | Palantir | 6 sales of $116–266M, under a 10b5-1 plan |
| KAYNE | Altus Midstream | $143M purchase |

Only 8 of the ML top 20 are direction-matched material events, compared with all 20 of the `rule_score` top 20. The full table is in `~/iw_full_logs/8-alerts_summary.log`.

## Errors

**No step failed in this run**, and nothing had to be fixed. Each Spark log contains one `GoogleCloudStorageImpl: Ignoring exception … verified object already exists` INFO line from the event-log writer, which is harmless.

The full run worked first time because of fixes made during the earlier phases:

| Problem | Fix |
|---|---|
| SUBMISSION headers changed in 2023q1 | Per-quarter reads, unioned by column name |
| Typo dates before 1582 | Parquet `datetimeRebaseMode` set to CORRECTED for reads and writes |
| 3 GiB per-user memory cap on the master | All heavy jobs run on YARN |
| No scikit-learn, pandas or pyarrow on the cluster | `~/iw_pylibs.zip` shipped with `--archives` |

Code changes for this phase:
- `config.py`: `IW_RUN` / `IW_MIN_YEAR` switch (paths under `shared/full/`, `MIN_YEAR` 2015).
- `export_mr_input.py`: `--start` now defaults to `config.MIN_YEAR`.
- `checks/routine_summary.py` and `checks/returns_verify.py`: read paths and `MIN_YEAR` from config instead of hard-coding them.
- New: `scripts/run_full.sh`.

## Data findings (not fixed)

1. **The same block can be reported by several insiders.** On 2022-04-26, the same Carvana purchase ($68M: 850,000 shares at $80, indirect) appears in two Form 4s, one by Ernest Garcia II and one by Ernest Garcia III. Each lists two identical lots. Summing `value` across insiders double-counts such blocks. Deduplicating across filings on (issuer, date, shares, price) would catch these.
2. **`percentile_approx` depends on partitioning,** so the material cutoff moved by 0.0001 between the local and YARN runs. Use the stored `material_cutoff` rather than recomputing it.
3. **More `price_outlier` and `no_close` trades before 2021.** Older years have more delisted tickers (no Stooq prices) and more unadjusted splits, so 27% of full-run trades are `no_close` vs 16% in 2021–2025.
