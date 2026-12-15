# Phase 9: course checks (space test, Iceberg) and proposal items (summary counts, flag returns, bronze)

Run on 2026-12-14/15. The cluster steps use `scripts/space_test.sh` and `scripts/run_eval.sh` (`IW_RUN=full`, YARN). Tests: `tests/test_eval.py`. Only new paths were written: `insider/space_test` (deleted at the end), `gold/summary_counts` and `gold/iceberg_test`.

## 1. Space test (Prof. Patel)

**Procedure** (`scripts/space_test.sh`):
1. Copy the source zips on the master and extract them.
2. Copy the copied zips and the extracted Form 3/4/5 TSVs and Stooq files into HDFS `insider/space_test`.
3. Record `df -h`, `hdfs dfs -count -q` and `hdfs dfs -du` before, at peak and after.
4. Delete every copy.

Full log: `runs/space_test_2026-12-14.txt`.

**Two notes:**
- **Size.** The source zips are **2.5 GB** in 92 zip files: the Form 3/4/5 quarters, `submissions.zip` 1.6 GB and Stooq `d_us_txt.zip` 0.5 GB. `~/sec_zips` is 4.2 GB in total because it also holds the EDGAR index files. There is no single ~25 GB zip. The ~25 GB figure matches the HDFS peak of an earlier test on 2026-11-12 (27.5 GB; `runs/space_test_2026-11-12.txt`). That test copied the extracted raw layer inside HDFS and recorded no `df -h`.
- **HDFS file quota.** The ~1M extracted submissions JSON files stayed on local disk only. The user's HDFS name quota is 300K files, and copying them one per file would exceed it. (The pipeline stores them as one JSON Lines file.)

| Step | Result |
|---|---|
| Copy zips (local) | 2.5 GB in 106 s |
| Extract (local) | **13 GB, 1,011,633 files** in 313 s (submissions 7.6 GB, Stooq 1.8 GB, Form 3/4/5 about 90 MB per quarter) |
| `hdfs dfs -put` (zips + TSVs + Stooq files) | **6.9 GB, 13,829 files** in 4,712 s. Almost all of the time went to the 13,343 small Stooq files: HDFS handles many small files slowly. |

| | Before (23:15) | Peak (00:41) | After (00:42) |
|---|---|---|---|
| `df -h /home` (3.2 TB, shared) | 1.1T used, **34%** | 1.1T, **35%** (+15 GB in `iw_space_test_tmp`) | 1.1T, **34%** |
| `df -h /tmp` | 40G, 22% | 40G, 22% | 40G, 22% |
| HDFS user (`count -q`): used / files | **16.5 GB** / 20.4K | **23.4 GB** / 33.9K | **16.5 GB** / 20.4K |
| HDFS user: space quota left | 483.5 of 500 GB | 476.6 GB | 483.5 GB |
| `hdfs dfs -du insider/space_test` | — | **6.9 GB** (zips 2.4, extracted 4.5) | deleted |

- **Replication:** HDFS usage rose by exactly the content size (6.9 GB), so this directory is stored with **replication 1**, the same single-copy setup as `raw/` (README).
- **Cleanup:** both copies were deleted, and every number returned to its value before the test.

## 2. Iceberg vs Parquet (`jobs/analysis/iceberg_test.py`)

- **How Iceberg was loaded:** Apache Iceberg 1.6.1 as a **Spark runtime package** (`--packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1`), with nothing installed on the cluster.
- **Catalog:** a Hadoop catalog `iw` with its warehouse at `gold/iceberg_test`.
- **Tables:** two gold tables written as Iceberg v2: the same rows (row counts checked), partitioned by quarter, Parquet data files with snappy compression. So the table format is the only intended difference.
- **Timing:** each query ran 5 times per format, alternating the order, and the median is reported. The query results matched between formats.

| Table (1,209,950 rows) | Parquet data | Iceberg data (+ metadata) | Iceberg write |
|---|---|---|---|
| `alerts_v2` | 110.9 MB, 87 files | 107.3 MB, 44 files (+0.05 MB, 4 files) | 15.8 s |
| `trade_returns` | **190.6 MB, 5,632 files** | **102.5 MB, 44 files** (+0.05 MB) | 22.5 s |

| Query (median of 5) | `alerts_v2` Parquet / Iceberg | `trade_returns` Parquet / Iceberg |
|---|---|---|
| `count(*)` | 0.44 s / 0.23 s | **6.33 s / 0.14 s** |
| group by quarter, P/S: count, sum, avg | 0.56 / 0.54 s | **8.00 / 0.41 s** |
| one quarter, filtered (partition pruning) | 0.21 / 0.24 s | 0.38 / 0.16 s |

**Reading it honestly**
- **`alerts_v2`** was already stored in reasonably sized files. There the formats are about even: −3% size, the same aggregate and filter times. The count is faster on Iceberg because it can answer `count(*)` from its metadata (row counts in the manifests) without reading the data files.
- **`trade_returns`** gets about 20× faster and 46% smaller. That is mostly **file compaction**, not the table format: the Parquet table had 5,632 small files, about 128 per quarter (the shuffle-partition count), and the Iceberg write produced one file per quarter. Rewriting the Parquet table with `repartition("quarter")` would recover most of this. What Iceberg adds on top:
  - a snapshot/metadata layer, so the file list is read from a manifest instead of an HDFS directory listing;
  - metadata-only counts;
  - schema evolution, time travel (`<table>.snapshots`) and atomic overwrites.

  None of those was needed by the batch pipeline.
- **Decision:** the pipeline stays on plain Parquet. That was the proposal's stated fallback ("Apache Iceberg format (plain Parquet if Iceberg is not available on Dataproc)"). Iceberg *is* usable as a runtime package, as shown here. The report's "Changes in technology" section should say that Parquet was kept to avoid migrating validated tables late in the project, and that the measured gain came from file layout.

## 3. Summary counts (`jobs/analysis/summary_counts.py` → `gold/summary_counts`)

One long table, one row per (dimension, key). It is in `gold/summary_counts` (Parquet) and `runs/summary_counts.csv`. The dimensions are `total`, `company` (one row per issuer CIK, labelled with its latest ticker and name), `year`, `event_type` (the linked 8-K's type), `owner_role` and `trans_code`.

Two flags are counted:
- **`strong`:** the v2 strong alert, the flag the dashboard shows.
- **`proposal_flag`:** the proposal's own definition: the linked 8-K is material, the trade is on its side, and the insider is opportunistic that year.

| Dimension | Highlights |
|---|---|
| Total | 1,209,950 trades in 574,321 filings ($2.21T). **3,176 strong** (1,895 filings), 2.6 per 1,000 trades. **3,060 proposal flags** (1,355 filings). |
| Year | Strong alerts peak in 2020–21 (655 and 651, about 5 per 1,000). Proposal flags are 0 in 2015–2017 because the label needs three prior years. A few typo trade dates (e.g. year 0025, kept as filed) give extra year rows. |
| Event type | Earnings 8-Ks (2.02): 1,346 strong (5.5 per 1,000). Other: 1,100. Agreements (1.01): 378. Executive changes (5.02): 352. No 8-K within 30 days: 0 by construction. |
| Role | Officers 1,905 strong (2.6 per 1,000). Directors 765 (2.5). 10% owners 486 (**3.6**). Other 20. |
| P / S | Purchases 974 (3.1 per 1,000). Sales 2,202 (2.5). |
| Company | 8,758 companies. Top by strong alerts: eXp World (AGNT) 104, Appian (APPN) 97, International Seaways (INSW) 90. These are multi-lot campaigns, e.g. AGNT's 104 trades are 24 filings. |

## 4. Returns after flagged trades vs all other trades (`jobs/analysis/flag_returns.py`)

This is the proposal's evaluation: "flags should be followed by larger moves".
- **Signed return:** `ar` for purchases and `−ar` for sales, so positive means the trade was on the right side.
- **Sample:** 2015–2025 trades with returns.
- **CIs:** 95%, from a bootstrap resampling insiders jointly across both groups.
- **`ar_60_ex_event`:** removes the linked 8-K's own [−1, +5] move. Both flags *require* a material 8-K in the trade's direction, and that move sits inside the return window, so this is the less circular comparison.

| Strong alert vs other (all trades) | Flagged (n) | Other (n) | Difference [95% CI] |
|---|---|---|---|
| ar_5 | +5.59% (3,167) | +0.47% (885,119) | +5.12 [+4.26, +5.98] |
| ar_20 | +16.62% | +0.67% | +15.95 [+14.74, +17.09] |
| ar_60 vs SPY | +25.00% (3,033) | +0.88% (862,677) | **+24.11 [+21.75, +26.51]** |
| ar_ew_60 | +23.59% | −0.52% | +24.11 [+21.78, +26.26] |
| ar_mm_60 | +34.26% | +5.24% | +29.02 [+25.74, +32.47] |
| **ar_60 without the 8-K's own move** | +0.81% | +0.84% | **−0.03 [−2.43, +2.30]** |

- **By trade type:** the pattern holds for purchases (ex-event −2.73 [−7.51, +2.08]) and for sales (+1.21 [−1.72, +4.04]).
- **Proposal flag:** ar_60 difference +22.03 [+18.31, +26.02]; ex-event −1.91 [−5.65, +2.10].

**Plain English**
- **Yes:** flagged trades are followed by much larger moves in the trade's direction, about +24 pp over 60 days. That is the proposal's evaluation criterion, and it passes.
- **But the gap is the 8-K itself.** Remove the linked 8-K's own move and flagged trades do no better than other trades (−0.03 pp, CI ±2.4). The flags find trades placed before big news, which is what they are built to do. They don't find trades that keep paying off beyond that news.
- This is consistent with Phase 6: the trade-time parts of the score don't predict the 8-K.

## 5. Bronze layer: skipped

The proposal's objective 1 described bronze (raw) tables with a source file and load date on each row.

**Why it was skipped:**
- **The lineage already exists.** `raw/` is a read-only, single copy whose paths carry the source quarter and table (`form345/<YYYYqN>/<TABLE>.tsv`). The original zips are kept in `raw/zips/`, and every silver row keeps `quarter` and `accession_number`.
- **A standalone bronze copy is cheap but adds nothing.** One job and about 1 GB, but nothing would read it: just a second copy of `raw/` with two extra columns.
- **A real bronze layer is not cheap.** It means `ingest_clean.py` reads bronze instead of `raw/`, which means rerunning silver and every gold step (returns, MapReduce, alerts, v2, 5f, Phase 6, the dashboard export). That is about 1–2 hours of cluster time, plus re-checking every number cited in `runs/` and on the dashboard just before the demo.

The report should list this under "Changes in technology".
