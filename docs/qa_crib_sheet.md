# InsiderWatch: Q&A crib sheet

Ownership is from the git history (pull requests #1–#10): **V** = Vanshika, **D** = Deeksha, **R** = Rithwik. Details are in `runs/<phase>.md`.

## Every phase in 2–3 sentences

- **Load (V).** Downloads 44 quarters of SEC Form 3/4/5 data sets, the EDGAR form indexes and submissions, Stooq daily prices and the SEC ticker map, and lays them out read-only under HDFS `raw/` (about 14.6 GB). *Tools:* bash, Python, HDFS.
- **1. Clean (V).** Spark joins the Form 4 tables into one row per open-market purchase or sale, keeps the latest amendment and maps each company to a ticker: 1,249,337 trades. Prices are checked against the close and flagged (e.g. split-adjusted) instead of dropped. *Tools:* PySpark on YARN.
- **2. Routine labels (V).** A Hadoop Streaming MapReduce job (Python mapper and reducer) labels each insider-year routine if they traded in the same calendar month in each of the last three years, else opportunistic: 210,408 labels, 0 mismatches against a Spark SQL recheck. *Tools:* Hadoop Streaming.
- **3. Events and returns (V).** Every 8-K (799,577) with its item codes, and the abnormal return (stock minus SPY) after each 8-K and each trade. A material 8-K is the top 10% of 5-day moves (|ar_5| ≥ 16.6%). *Tools:* Spark.
- **4. Alerts (V).** Each trade links to the company's next 8-K within 30 trading days. The rule score (0–100) gives 40 points for a material 8-K in the trade's direction, plus timing, size, role, history and 10b5-1 parts. An Isolation Forest gives an anomaly score. Strong alert = rule ≥ 70 and ML ≥ 95: 3,176 trades in 1,895 filings. *Tools:* Spark, scikit-learn.
- **5a/5b. Replication (V).** Routine vs opportunistic insiders show no difference in later returns, at trade level and in calendar-time portfolios (spread −0.00% a month for purchases, t = −0.01).
- **5c. Placebo (V).** Each cluster of trades is moved to a random date 100 times. When a material 8-K follows, real trades are on the right side 51.7% of the time vs 44.2% (z = +12.6). They are followed by one less often (5.4% vs 6.7%: blackout windows).
- **5d/5e/5g. 10b5-1 plans and earnings (V).** A plan flag from footnotes covers both periods (89% of ticked boxes), with the plan age parsed from adoption dates. Blackout windows: non-plan insiders make 11% of trades in the 20 days before earnings vs 33% by chance. The plan edge fell after the 2023 rule per trade (+7.9 → +3.0 pp), but not significantly per company.
- **5f. SEC cases (R).** Peizer (Ontrak): all 180 lots found, but no prices exist, so he is caught only by the `review_young_plan` flag. Peterman and Garelick have no Form 4 trades near the news. Yahoo prices were added for 8 validated tickers.
- **6. ML model (R).** Gradient-boosted trees and logistic regression predict, at filing time, whether favorable material news follows. They use a leak-free cutoff from training years only and a time split (test 2023–2025). GBT ROC-AUC 0.79, top 5% about 4× the base rate; it mostly learns volatility and the earnings calendar. *Tools:* Spark ML.
- **7. Full run (V).** Phases 1–4 for 2015–2025 on YARN in 35 min 49 s.
- **8. Kafka (D).** March 2025 is replayed through Kafka; Spark Structured Streaming scores trades at filing and updates them when the 8-K's move is known (stream-stream join with watermarks). Live = batch for 93.6%; 36 of 37 batch alerts crossed live. *Tools:* Kafka, Structured Streaming.
- **9. Checks (V).** The space test (2.5 GB zips → 13 GB extracted; HDFS 16.5 → 23.4 → 16.5 GB) and Iceberg vs Parquet (gain from file compaction). Summary counts. Flagged trades gain +24.1 pp, but −0.03 pp without the 8-K's own move.
- **10. LLM labels (D built, R ran).** Gemini labelled 300 sampled 8-Ks. Event type matches the SEC item codes for 93%. Agreement with Claude reference labels is 89% for event type, but sentiment and materiality are only 15 and 9 points above always answering "neutral" and "no".
- **Dashboard (D).** Streamlit: overview, search, company timeline, top alerts, timing test; Parquet export (MongoDB optional).

## Likely questions

1. **Does a strong alert mean insider trading?** No. It means "worth review": a material 8-K followed in the trade's direction, plus an unusual profile. The timing edge is real in aggregate (51.7% vs 44.2%), but weak for any single trade.
2. **Why a placebo test instead of comparing to 50%?** Random-date sales are "wrong" more often than right (41.9%), because material moves after random dates lean up. The fair baseline is the same trades on random dates, clustered so lots of one filing move together.
3. **Why is MapReduce used for the labels?** The rule groups each insider's whole history: a natural map (insider, year, month) → reduce (per insider) job. We checked it against a Spark SQL recomputation: 0 mismatches.
4. **Why didn't "opportunistic" predict returns, unlike the 2012 paper?** Different period (COVID, the 2021 rally, 2022), a three-year history requirement that leaves 73% of trades unlabelled, and wide confidence intervals. Better benchmarks and portfolios didn't change it.
5. **Why not Iceberg?** We tested it as a runtime package. The 20× faster reads on `trade_returns` came from compacting 5,632 small files into 44, not from the format; on `alerts_v2` the two were even. Parquet was kept to avoid migrating validated tables late.
6. **Why only 300 8-Ks for the LLM?** Dataproc has no GPU. Event-type quality can be measured on a sample, and the free API tier cost $0.
7. **Are the LLM numbers accuracy?** No. The 89% is agreement with labels from a second model (Claude Opus), not human labels. The independent check is the 93% match with SEC item codes.
8. **How did you avoid leakage in the ML model?** Every feature is known at filing time, a unit test bans post-trade features, the materiality cutoff comes from training years only, and trades whose label window crosses a split are purged.
9. **Why does Peizer, a real SEC case, not get a strong alert?** Ontrak has no prices in Stooq or Yahoo, so its 8-Ks can't be judged material, and the 40-point event part is missing. The young-plan review flag still surfaces all 180 of his sales.
10. **What was the hardest engineering problem?** The shared master's 3 GiB per-user memory cap. It killed local Spark runs, the Kafka consumer and one analysis rerun, so heavy jobs run on YARN in client mode with small drivers.
