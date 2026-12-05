# Phase 2 run: routine vs opportunistic insiders (MapReduce)

Run on 2026-12-05 on `nyu-dataproc-m`.

## Pipeline

| Step | What | Command | Result |
|---|---|---|---|
| 1 | Rebuild `silver_trades` for 2021q1–2025q4 | `jobs/ingest_clean.py --quarters 2021q1,…,2025q4 --tables trades` (`local[4]`, client, 1600m) | **574,040 rows**, 20 quarter partitions |
| 2 | Slim MR input | `jobs/export_mr_input.py --start 2021 --end 2025` | 191,697 distinct `owner_cik  year  month` lines, 43,948 insiders, in `shared/mr_input/` |
| 3–4 | Hadoop Streaming | `mapred streaming … -mapper "python3 mapper.py" -reducer "python3 reducer.py" -cmdenv MIN_YEAR=2021`, 4 reducers on YARN, `job_1788279331828_14356` | 90,681 insider-year labels in `shared/routine/` |

Rule for an insider in year Y (evaluated for every year the insider traded):
- If Y−3 < 2021, the label is `insufficient_history`.
- Otherwise, if some calendar month has trades in Y−1, Y−2 and Y−3, the label is `routine`.
- Otherwise the label is `opportunistic`.

Output line format: `owner_cik  year  label  months`, where `months` lists the calendar months that met the rule, or `-` if none.

Checks:
- **Hadoop counters:** 191,697 map inputs and 191,697 map outputs, with 0 malformed lines. Reduce groups were 43,948, one per insider.
- **Independent recomputation:** the same rule written in Spark SQL (self-joins over `mr_input`) gives 90,681 rows and **0 mismatches** against the MapReduce output.

## silver_trades 2021q1–2025q4

574,040 rows.

| trans_code | 10% owner | director | officer | other |
|---|---:|---:|---:|---:|
| P | 23,578 | 51,737 | 48,224 | 3,566 |
| S | 41,651 | 96,163 | 305,084 | 4,037 |

| Check | Rows |
|---|---:|
| null `ticker` | 3,613 |
| null `trans_date` | 0 |
| `price == 0` | 1,565 |
| `trans_date` before 2000 | 7 |

## Labels per year

| Year | routine | opportunistic | insufficient_history | Total |
|---|---:|---:|---:|---:|
| 2021 | 0 | 0 | 20,749 | 20,749 |
| 2022 | 0 | 0 | 17,630 | 17,630 |
| 2023 | 0 | 0 | 17,785 | 17,785 |
| 2024 | 1,756 | 15,993 | 0 | 17,749 |
| 2025 | 1,795 | 14,973 | 0 | 16,768 |
| **All** | **3,551** | **30,966** | **56,164** | **90,681** |

With data starting in 2021, only 2024 and 2025 can be labeled. In those two years, about 10% of insider-years are routine.

## 5 example insiders

`History` lists the months traded in each year, as `year:months`. `Value` is the total trade value in that year.

| owner_cik | Insider | Role | Issuer | Year | Label | Matching months | Trades (buys) | Value | History |
|---|---|---|---|---|---|---|---|---|---|
| 1207097 | STAHL MURRAY | officer | RENN Fund, Inc. | 2025 | routine | 1–12 | 1,865 (1,865) | $0.80M | Every month of 2021–2025 |
| 1666120 | Cannon-Brookes Michael | officer | Atlassian Corp | 2025 | routine | 10, 11, 12 | 1,646 (0) | $395.56M | 2022: 10–12; 2023–2025: every month |
| 1264473 | Liuzza Nicholas Reyland JR | officer | Beeline Holdings, Inc. | 2025 | opportunistic | – | 193 (191) | $1.87M | 2021: 5; 2022: 3,4; 2023: 3; 2024: 12; 2025: 3–6 |
| 1580144 | Pleasant Lake Partners LLC | 10% owner | 1 800 FLOWERS COM INC | 2025 | opportunistic | – | 196 (182) | $76.82M | 2023: 9–12; 2024: 1,2; 2025: 1–7,10 |
| 1666120 | Cannon-Brookes Michael | officer | Atlassian Corp | 2023 | insufficient_history | – | 1,673 (0) | $369.83M | 2023 − 3 = 2020, before the data starts |

How the examples were picked:
- **Routine:** the 2025 insiders with the most trades.
- **Opportunistic:** the 2025 insiders with the most buys.
- **Insufficient history:** the 2023 insider with the most trades.

Cannon-Brookes shows a limit of the rule. A steady seller who started in October 2022 only matches on October–December in 2025. Liuzza bought in March in 2022, 2023 and 2025 but not in 2024, so 2025 is opportunistic.

## Issues found (not fixed)

- **Mismatched SUBMISSION headers:** the files changed in 2023q1, when the `AFF10B5ONE` column was added, and a single multi-file CSV read would have shifted columns by position. Fixed in `ingest_clean.py` by reading each quarter separately and combining by column name. As a result, `aff_10b5_1` is null before 2023.
- **Dates before 1582:** some typo dates (e.g. year 0025) made the Parquet write fail. They are now stored as parsed (`datetimeRebaseModeInWrite=CORRECTED`). 7 rows have `trans_date` before 2000. They are excluded from the MapReduce input, which only keeps 2021–2025.
- **Bad `value` outliers:** 220 trades have `value` over $1B, and 104 over $10B. They look like filers entering a total dollar amount as the price, for example RARE ELEMENT RESOURCES at 244M shares × $29.3M. They don't affect the labels, which use only insider, year and month, but they need a cap or filter before any dollar-volume analysis.
- **Joint filings:** an insider who is the lower-CIK co-filer on a joint filing is credited with the trade. Other co-filers on that filing are not.
