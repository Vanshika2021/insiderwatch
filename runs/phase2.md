# Phase 2 run: routine vs opportunistic insiders (MapReduce)

Run on 2026-12-05 on `nyu-dataproc-m`. Updated the same day with the revised rule below. Only the MapReduce step was rerun; `silver_trades` and `mr_input` were not rebuilt.

## Pipeline

| Step | What | Command | Result |
|---|---|---|---|
| 1 | Rebuild `silver_trades` for 2021q1–2025q4 | `jobs/ingest_clean.py --quarters 2021q1,…,2025q4 --tables trades` (`local[4]`, client, 1600m) | **574,040 rows**, 20 quarter partitions |
| 2 | Slim MR input | `jobs/export_mr_input.py --start 2021 --end 2025` | 191,697 distinct `owner_cik  year  month` lines, 43,948 insiders, in `shared/mr_input/` |
| 3–4 | Hadoop Streaming | `mapred streaming … -mapper "python3 mapper.py" -reducer "python3 reducer.py" -cmdenv MIN_YEAR=2021`, 4 reducers on YARN, `job_1788279331828_14359` | 90,681 insider-year labels in `shared/routine/` |

Rule for an insider in year Y (evaluated for every year the insider traded):
- If Y−3 < 2021, or the insider has no trades in any one of Y−1, Y−2 and Y−3, the label is `insufficient_history`.
- If they traded in all three prior years and some calendar month is common to all three, the label is `routine`.
- If they traded in all three prior years but no month is common, the label is `opportunistic`.

Output line format: `owner_cik  year  label  months`, where `months` lists the calendar months common to Y−1, Y−2 and Y−3, or `-`.

Checks:
- **Hadoop counters:** 191,697 map inputs and 191,697 map outputs, with 0 malformed lines. Reduce groups were 43,948, one per insider.
- **Independent recomputation:** `jobs/checks/routine_summary.py` recomputes the rule in Spark SQL over `mr_input`. It gives 90,681 rows and **0 mismatches** against the MapReduce output.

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
| 2024 | 1,756 | 2,294 | 13,699 | 17,749 |
| 2025 | 1,795 | 2,147 | 12,826 | 16,768 |
| **All** | **3,551** | **4,441** | **82,689** | **90,681** |

What the numbers show:
- **Who gets a label:** only 2024 and 2025 can be labeled. In those years, 4,050 and 3,942 insiders traded in all three prior years.
- **Routine share:** among those insiders, 43% in 2024 and 46% in 2025 are `routine`.
- **Effect of the rule change:** the old rule called anyone with a gap `opportunistic`. The new rule moved 26,525 insider-years in 2024–2025 from `opportunistic` to `insufficient_history`. `routine` counts are unchanged.

## 5 example insiders

`History` lists the months traded in each year, as `year:months`. `Value` is the total trade value in that year.

| owner_cik | Insider | Role | Issuer | Year | Label | Common months | Trades (buys) | Value | History |
|---|---|---|---|---|---|---|---|---|---|
| 1207097 | STAHL MURRAY | officer | RENN Fund, Inc. | 2025 | routine | 1–12 | 1,865 (1,865) | $0.80M | Every month of 2021–2025 |
| 1666120 | Cannon-Brookes Michael | officer | Atlassian Corp | 2025 | routine | 10, 11, 12 | 1,646 (0) | $395.56M | 2022: 10–12; 2023–2025: every month |
| 1264473 | Liuzza Nicholas Reyland JR | officer | Beeline Holdings, Inc. | 2025 | opportunistic | – | 193 (191) | $1.87M | 2021: 5; 2022: 3,4; 2023: 3; 2024: 12; 2025: 3–6 |
| 1484148 | Turtle Creek Asset Management Inc. | 10% owner | JELD-WEN Holding, Inc. | 2025 | opportunistic | – | 118 (118) | $10.76M | 2022: 3,4,6,8–12; 2023: 1,3,5,12; 2024: 1,2,11; 2025: 1–5 |
| 1700548 | GARCIA ERNEST C. III | officer | CARVANA CO. | 2025 | insufficient_history | – | 1,991 (0) | $342.47M | 2022: 4; 2023: none; 2024: 3,4,5; 2025: 5–10 |

How the examples were picked:
- **Routine:** the 2025 insiders with the most trades.
- **Opportunistic:** the 2025 insiders with the most buys.
- **Insufficient history:** the 2025 insider with the most trades.

Why each example got its label:
- **Liuzza:** traded in each of 2022–2024, but in different months (2022: 3,4; 2023: 3; 2024: 12), so no month is common and 2025 is opportunistic.
- **Turtle Creek:** traded every year, but 2024's months (1, 2, 11) share nothing with both 2022 and 2023, so 2025 is opportunistic.
- **Garcia:** a heavy seller with no trades in 2023, so 2025 is insufficient_history. Under the old rule it was opportunistic.

## Issues found (not fixed)

- **Mismatched SUBMISSION headers:** the files changed in 2023q1, when the `AFF10B5ONE` column was added, and a single multi-file CSV read would have shifted columns by position. Fixed in `ingest_clean.py` by reading each quarter separately and combining by column name. As a result, `aff_10b5_1` is null before 2023.
- **Dates before 1582:** some typo dates (e.g. year 0025) made the Parquet write fail. They are now stored as parsed (`datetimeRebaseModeInWrite=CORRECTED`). 7 rows have `trans_date` before 2000. They are excluded from the MapReduce input, which only keeps 2021–2025.
- **Bad `value` outliers:** 220 trades have `value` over $1B, and 104 over $10B. They look like filers entering a total dollar amount as the price, for example RARE ELEMENT RESOURCES at 244M shares × $29.3M. They don't affect the labels, which use only insider, year and month, but they need a cap or filter before any dollar-volume analysis.
- **Joint filings:** an insider who is the lower-CIK co-filer on a joint filing is credited with the trade. Other co-filers on that filing are not.
