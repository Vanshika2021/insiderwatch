---
title: InsiderWatch
subtitle: A Big Data Pipeline for Surveillance of Corporate Insider Trading
course: CS-GY 6513 Big Data, Section C · Prof. Amit Patel
term: Fall 2026
authors: Vanshika Agrawal (va2652); Deeksha Ravishankar (dr3956); Rithwik Amajala (sa9880)
repo: https://github.com/Vanshika2021/insiderwatch
---

# 1. Executive summary

**Project name.** InsiderWatch.

**Brief summary.** Corporate insiders must report every trade in their company's stock to the SEC on Form 4. InsiderWatch joins eleven years (2015–2025, 44 quarters) of public SEC data with daily stock prices to ask one question at scale: do insiders trade shortly before big company news, and on the right side of it? It runs on NYU's Dataproc cluster with HDFS, Spark on YARN, Hadoop MapReduce and Kafka.

The pipeline produces:

- **1,249,337** open-market insider purchases and sales (`silver_trades`);
- **799,577** 8-K filings with their item codes (`silver_events`);
- **17,296,637** daily closes for 10,869 tickers (`silver_prices`);
- abnormal-return tables for 430,401 priced 8-Ks and 1,209,950 trades;
- a routine/opportunistic label for 210,408 insider-years, from a Hadoop Streaming job;
- a score for every trade and **3,176 strong alerts** in 1,895 filings.

Alerts are labelled "worth review" everywhere: they are not evidence of wrongdoing. On top of the pipeline we ran a set of statistical tests, an ML model, a live Kafka replay, a Streamlit dashboard and an LLM labelling step for 8-Ks.

**Team.** Vanshika Agrawal (va2652): data pipeline, MapReduce, alerts and the analyses. Rithwik Amajala (sa9880): unit tests, the ML model, the SEC-case fixes and the LLM run. Deeksha Ravishankar (dr3956): the dashboard, the Kafka stream and the LLM pipeline.

**Objectives.**

1. Load the SEC insider data sets, EDGAR filing indexes and daily prices into HDFS, and clean them with Spark into raw, silver and gold tables.
2. Label each insider-year as routine or opportunistic with a MapReduce job, following Cohen, Malloy and Pomorski (2012).
3. Build an events table of every 8-K with its SEC item codes, and measure the stock's abnormal return after each one.
4. Link each trade to the company's next 8-K within 30 trading days and score it.
5. Test whether insiders time their trades better than chance, and check the system against public SEC enforcement cases.
6. Replay filings through Kafka and score trades live with Spark Structured Streaming.
7. Serve the results on a dashboard, and label a sample of 8-Ks with an LLM.

**Technologies used.** HDFS on NYU Dataproc; Apache Spark 3.5.3 (PySpark) on YARN; Hadoop MapReduce through Hadoop Streaming (Python mapper and reducer); Apache Kafka with Spark Structured Streaming; scikit-learn (Isolation Forest) and Spark ML (logistic regression, gradient-boosted trees); Parquet, with Apache Iceberg 1.6.1 tested as a runtime package; Streamlit dashboard (Parquet, or MongoDB as an optional backend); the Google Gemini API for 8-K labels; pytest for unit tests.

**Key results.**

| Question | Answer |
|---|---|
| Do insiders beat chance? | When a material 8-K follows a trade, the trade is on the right side **51.7%** of the time vs **44.2%** for random dates (+7.5 pp, clustered z = +12.6) |
| Does "opportunistic" predict returns? | No. The opportunistic − routine spread is −0.00% a month for purchases (t = −0.01) and −0.10% for sales (t = −0.53) |
| Do blackout windows show up? | Yes. Non-plan insiders make 11.1% of their trades in the 20 trading days before earnings, vs 33.3% by chance, and 61.6% in the 20 days after |
| Did the 2023 10b5-1 rule shrink the plan edge? | Only trade-weighted (+7.9 → +3.0 pp). Weighting each company equally, +9.2 → +6.1 pp, a change that is not significant |
| Can we predict news at trade time? | Somewhat: GBT ROC-AUC 0.79 on 2023–2025, top 5% about 4× the base rate, driven by the stock and news calendar rather than the insider |
| Does the live stream match batch? | Final live score = batch score for 93.6% of 10,449 replayed trades; 36 of 37 batch alerts crossed the line live |
| How good are the LLM labels? | Event type matches the SEC item codes for 93% of filings with a definite item type |

# 2. Code execution instructions

The repository's README explains the code at a high level, phase by phase, and gives the run command for every job: **https://github.com/Vanshika2021/insiderwatch** (README sections "How the code works", "Jobs", "Full 2015–2025 run", "Dashboard" and "Tests"). Table layouts are in `SCHEMA.md`, and every run's method and results are in `runs/`.

**Where things run.** Everything large runs on the NYU Dataproc master, from `~/insiderwatch`, submitting Spark jobs to YARN in client mode. Two cluster rules shape every command:

- the default deploy mode is cluster, so `--deploy-mode client` must be given;
- each user on the master is capped at 3 GiB of memory, so drivers stay at 1 GB.

Python libraries the cluster lacks (pandas, pyarrow, scikit-learn) are installed once into `~/iw_pylibs` and shipped to executors as `~/iw_pylibs.zip`.

**Order of the phases.**

| Step | What | How to run |
|---|---|---|
| Data | Download the SEC and Stooq files and load them into HDFS `raw/` | `scripts/download_missing.sh`, then `scripts/load_hdfs.sh` (inside tmux) |
| Phases 1–4, 7 | Silver tables, MapReduce labels, returns, alerts, full 2015–2025 run | `scripts/run_full.sh` (10 steps; resumable with a step number) |
| Phase 5a–5g | Statistical analyses | `jobs/analysis/replication.py`, `scripts/run_phase5b.sh`, `jobs/analysis/placebo.py`, `scripts/run_phase5d.sh`, `scripts/run_phase5e.sh`, `scripts/run_phase5f.sh`, `scripts/run_phase5g.sh` |
| Phase 6 | Trade-time ML model | `scripts/run_phase6.sh` |
| Phase 8 | Kafka live replay | `scripts/run_kafka_demo.sh <netid> 2025-03 10`, then `tmux attach -t iw-kafka` |
| Phase 9 | Space test, Iceberg test, summary counts, flag returns | `scripts/space_test.sh`, `scripts/run_eval.sh` |
| Phase 10 | LLM labels for 300 8-Ks | `scripts/run_llm_labels.sh export / sample / fetch / label / sheet / evaluate` |
| Dashboard | Export on the cluster, app on a laptop | `jobs/export_dashboard.py` on YARN; `dashboard/fetch_export.sh` and `dashboard/run.sh` locally |

**Testing without the cluster.** `tests/fake_lake.py` builds a small fake data lake with the real table layouts; setting `IW_HDFS_HOME` points every job at it, so the real jobs run locally with `spark-submit --master local[2]`. The unit tests run with `pytest tests/` (136 tests; no cluster, no network).

# 3. Technological challenges

| Challenge | How we addressed it | Lesson |
|---|---|---|
| **3 GiB per-user memory cap on the master.** Local Spark runs and drivers were killed (exit 137): the trade-returns job in Phase 3, the Kafka consumer next to a Spark producer, one analysis rerun | Heavy jobs run on YARN in client mode with a 1 GB driver. The Kafka producer now dumps the month with Spark first, then publishes with plain Python | Size the driver for the shared master, not for the job |
| **A schema change in the SEC data.** SUBMISSION gained the `AFF10B5ONE` column in 2023q1, so a single multi-file read shifted columns by position | Each quarter is read separately and combined by column name | Never trust column positions across releases |
| **Typo dates** such as year 0025 broke the Parquet write | Dates are kept as parsed with the CORRECTED rebase mode, and readers set the same mode | Keep bad values and flag them; don't let them crash the job |
| **Split-adjusted prices.** Stooq closes are split-adjusted, so pre-split trades (NVDA, GOOGL, AMZN) looked 10–20× off | A `split_adjusted` flag when price/close is near a split factor (123,724 trades in the full run), instead of discarding them as outliers | Check outliers against a known mechanism before dropping them |
| **Price coverage.** Stooq lacks most delisted companies: 321,410 trades (about 26%) have no close, including Ontrak, an SEC case | Phase 5f added Yahoo prices for 8 tickers after validating each against its own Form 4 prices. Yahoo had no Ontrak data and started returning empty data mid-run, so we stopped | Free price sources can't close the gap; this is the project's main data limit |
| **Lot weighting.** One Form 4 often has many lots, and a few heavy sellers (MicroStrategy, Atlassian) dominate trade-level numbers | Clustered placebo draws (issuer, day and direction move together), issuer-weighted edges with an issuer bootstrap, and per-cluster ML metrics | Per-trade z-scores were about 4× too confident; always check the unit of analysis |
| **Leakage in the ML label.** The all-years materiality cutoff let later years set the bar for earlier ones | Cutoff from training years only (14.13%), purge trades whose label window crosses a split, and a unit test that bans post-trade features | Write a test for the leakage rule, not just a comment |
| **Streaming state.** The Kafka driver thrashed in garbage collection by re-broadcasting a 1.25M-row plan lookup every micro-batch | The lookup is limited to trades from 400 days before the month (134,712 rows) | Static lookups in a stream must be small |
| **HDFS small files and quotas.** Copying 13,343 small Stooq files took 4,712 s in the space test; the user name quota is 300K files | Submissions are stored as one JSON Lines file; Stooq as one combined CSV | Combine small files before they reach HDFS |
| **No GPU on Dataproc** for the planned LLM step | A hosted API (Gemini) on a 300-filing sample | Match the model plan to the hardware you have |

Sanity checks on cluster output caught two bugs in our own Phase 5g returns code: missing returns turned into the lowest winsorizing bound, and then a NaN broke the bootstrap. Both were fixed, covered by unit tests and rerun before any result was written up.

# 4. Changes in technology vs the proposal

| Proposal | What we did | Why | Impact |
|---|---|---|---|
| 200 hand labels to check the LLM | **75 reference labels made by a second model (Claude Opus)**, blind to the LLM's answers | Time | The check measures agreement between two models, not accuracy. Two models can share the same mistakes. The SEC item-code check (93% match) does not depend on either model |
| An open LLM on Ray/vLLM over all ~800k 8-Ks | **Gemini API on a stratified sample of 300 8-Ks** | The Dataproc cluster has no GPU. A CPU model would take about a minute per filing within the 3 GiB cap, and labelling everything through an API would cost money and take days on free-tier limits | Enough to measure label quality. The labels are not joined into the alert score |
| A separate bronze layer with source file and load date per row | **The read-only `raw/` zone serves as the bronze layer** | `raw/` already keeps a single copy with the source quarter and table in the path, plus the original zips; silver keeps `quarter` and `accession_number`. A real bronze layer would mean rerunning silver and every gold step (about 1–2 hours) and re-checking every cited number | Same lineage, no duplicate 1 GB copy, no risk to validated results |
| Tables in Apache Iceberg (Parquet as fallback) | **Parquet kept; Iceberg tested** as a runtime package on two gold tables | The measured gain came from file layout, not the format: `trade_returns` was 5,632 small Parquet files and Iceberg wrote 44. On `alerts_v2`, already in reasonable files, the two formats were about even | No migration of validated tables late in the project. Compacting Parquet would recover most of the gain |

# 5. Aspects not covered in the presentation

The talk covers the problem, the architecture and data, the timing test, the alerts, the SEC cases, the streaming and LLM add-ons, and the challenges. These are the results it leaves out, and the details behind the ones it shows.

## 5.1 The pipeline in numbers

- **Full run:** phases 1–4 for 2015–2025 ran on YARN in 35 min 49 s and wrote 779 MB of silver, gold and MapReduce output.
- **MapReduce check:** the Hadoop Streaming labels were recomputed independently in Spark SQL, with 0 mismatches.
- **Returns:** abnormal return = the stock's return minus SPY's over the same window. 430,401 8-Ks have a priced ticker. A material 8-K is the top 10% of 5-day moves, |ar_5| ≥ 16.6%.
- **Data quality:** 123,724 trades flagged `split_adjusted` (correct prices against split-adjusted closes), 32,561 `price_outlier` and 798 `value_outlier` trades kept but excluded from returns.

## 5.2 Routine vs opportunistic insiders did not replicate

Phases 5a and 5b tested the classic result that opportunistic insiders' trades predict returns better than routine ones. Over 2018–2025, none of the 24 trade-level differences (2 trade types × 6 return measures × mean/median) has a 95% confidence interval that excludes zero. The calendar-time portfolios give a spread of −0.00% a month for purchases (t = −0.01) and −0.10% for sales (t = −0.53). Better benchmarks (an equal-weighted index and a market model) and separate labels for purchases and sales do not change the answer. So the label carries little weight in the alert score.

![Median 60-day abnormal return by label and trade type, with insider-bootstrap 95% CIs (Phase 5a)](../runs/phase5a_chart.png){width=5.6}

## 5.3 Where the timing edge is

The placebo test moves every cluster of trades (same issuer, day and direction) to a random day within ±365 days, 100 times, and recomputes the same metrics. Real trades are followed by a material 8-K **less** often than random dates (5.38% vs 6.71%, z = −23.4). The gap is largest for earnings 8-Ks, which is what blackout windows produce. But when big news does follow, insiders are on the right side more often. By group, the edge over the random-date baseline is:

- **by role:** 10% owners +13.1 pp, officers +6.2, directors +5.5;
- **by event:** executive-change 8-Ks +10.5 pp, earnings +9.1.

![Direction match, real vs placebo, by breakdown (Phase 5c)](../runs/phase5c_breakdown.png){width=5.6}

## 5.4 Trading around earnings (blackout windows)

![Trading activity around earnings vs random dates, before and after the 2023 rule (Phase 5g)](../runs/phase5g_earnings.png){width=6.3}

Non-plan trades (orange) fall to about a third of the chance rate in the 20 trading days before earnings and rise to about twice chance just after: the blackout-window pattern. Plan trades (blue) are much flatter, because plans may trade during blackouts.

## 5.5 10b5-1 plans: age, and the 2023 rule

Phase 5d built a plan flag from Form 4 footnotes that covers both periods. It finds 89% of the plan checkboxes that filers ticked after April 2023. Phase 5e parsed the plan adoption date for 52% of the 520,394 plan-flagged trades. Measured with each company weighted equally, plans 30–89 days old show a +10.8 pp edge [+5.8, +15.7], above mature plans of 180+ days (+6.3 pp). Plans 90–179 days old do about as well (+10.2 pp), though, so a clean age gradient is not proven. Plans under 90 days old fell from 49,376 trades before April 2023 to 2,034 after, which shows the cooling-off rule working.

![Timing edge by 10b5-1 plan age (Phase 5e)](../runs/phase5e_plan_age.png){width=5.6}

Phase 5g added post-trade returns. After 2023, plan sales are followed by returns 2.9 pp higher (60-day, vs SPY) than non-plan sales relative to before (CI +1.0 to +4.8), weakly "less informed". But more than half of that comes from non-plan sales getting better timed. Plan purchases after 2023 are too few (3.4k) to judge.

![Plan vs non-plan, before and after 2023: returns and issuer-weighted timing edge (Phase 5g)](../runs/phase5g_plan.png){width=6.3}

## 5.6 Predicting news at trade time (ML model)

![Precision among the top k% of 2023–2025 test trades (Phase 6)](../runs/phase6_chart.png){width=6.3}

On the 2023–2025 test set, the gradient-boosted trees model has ROC-AUC 0.789. Its top 5% of trades are followed by favorable material news 24.7% of the time, against a 5.84% base rate. Its strongest features describe the stock and the news calendar (volatility, share price, recent filings, days since the last earnings 8-K), not the insider. The part of `rule_score` known at trade time does no better than chance (ROC-AUC 0.48).

## 5.7 Are flagged trades followed by larger moves?

Flagged trades (strong alerts) are followed by a signed 60-day abnormal return of +25.0%, against +0.9% for all other trades: a gap of +24.1 pp [+21.8, +26.5]. But the flag requires a material 8-K in the trade's direction, and that move sits inside the window. Once the linked 8-K's own 5-day move is removed, the gap is **−0.03 pp** [−2.43, +2.30]. The flags find trades placed before big news. They don't find trades that keep paying off beyond it.

## 5.8 Flag counts

`gold/summary_counts` counts flags per company, year, event type, role and trade direction:

| Dimension | Highlights |
|---|---|
| Total | 1,209,950 trades in 574,321 filings; 3,176 strong alerts (2.6 per 1,000 trades) in 1,895 filings |
| Year | Strong alerts peak in 2020–21 (655 and 651) |
| Event type | Earnings 8-Ks 1,346; other 1,100; agreements (1.01) 378; executive changes (5.02) 352 |
| Role | Officers 1,905 (2.6 per 1,000); directors 765; 10% owners 486 (3.6 per 1,000, the highest rate) |
| Company | 8,758 companies. Top: eXp World (104 trades in 24 filings), Appian (97), International Seaways (90) |

## 5.9 Storage: the space test and Iceberg

Prof. Patel's space test duplicated the 2.5 GB of source zips on the master, extracted them to 13 GB (1,011,633 files) and copied the zips and price/insider files into HDFS:

| | Before | Peak | After |
|---|---|---|---|
| Local disk (`df -h /home`, shared 3.2 TB) | 34% used | 35% | 34% |
| HDFS used by our user | 16.5 GB | 23.4 GB | 16.5 GB |
| HDFS test directory | – | 6.9 GB | deleted |

The Iceberg comparison wrote `alerts_v2` and `trade_returns` (1,209,950 rows each) as Iceberg 1.6.1 tables:

| Table | Parquet | Iceberg | Count query (median of 5) |
|---|---|---|---|
| `alerts_v2` | 110.9 MB, 87 files | 107.3 MB, 44 files | 0.44 s vs 0.23 s |
| `trade_returns` | 190.6 MB, 5,632 files | 102.5 MB, 44 files | 6.33 s vs 0.14 s |

## 5.10 Live vs batch scores

The Kafka replay of March 2025 streamed 10,449 trades and 16,434 8-Ks in 328 s. Results:

- **Agreement with batch:** the final live score equals the batch score (±0.5) for 93.6% of trades, and the linked 8-K is the same for 98.7%.
- **The rest:** most of the differences come from insider size history frozen at the start of the month, and from late Form 4 filings.
- **Timing:** at filing time no trade can reach the alert line (the maximum without the 8-K is 50 points). The score becomes decisive a median of **18 days** later, when the 8-K's move is known.

# 6. Lessons learned

- **Validate against the mechanism, not just the numbers.** Split-adjusted prices, footnote plan flags and the item-code check on LLM labels all came from asking why a number looked wrong before filtering it.
- **Choose the unit of analysis deliberately.** Lot-weighted statistics overstated our confidence about fourfold. Clustered and issuer-weighted versions changed two headline conclusions: the 10b5-1 drop and the ML model's top-1% precision.
- **Be careful with circular evaluations.** Strong alerts look perfect on any test that uses the 8-K they were built on. The honest checks (trade-time features, returns without the 8-K's own move) are much weaker. Saying so is part of the result.
- **Engineer for the shared cluster.** The 3 GiB cap, the HDFS file quota and small files shaped the code as much as the data did.
- **Test locally, and sanity-check cluster output.** The fake data lake and unit tests (136 today) caught problems before cluster runs. Comparing new results with earlier phases caught two bugs in Phase 5g before they reached a write-up.
- **Public Form 4 data has hard limits.** Two of the three SEC cases could not be found in Form 4 data at all: the trades were never reported, or came from someone else's account.

# 7. Future improvements

- **A second, complete price source** (e.g. CRSP through WRDS) to cover delisted companies. Missing prices are our largest blind spot, including the Ontrak case.
- **A placebo matched on price path,** drawing random dates with a similar prior return, to separate private information from momentum or contrarian timing.
- **Size-matched benchmarks.** Insider-traded stocks beat the equal-weighted market whatever the label or direction (about +0.65% a month after purchases, +0.68% to +0.79% after sales), which points to a stock characteristic rather than insider information.
- **An issuer-level cap or per-cluster weights** in the ML model, and joining the model's score with `rule_score` to order the review queue.
- **Live scoring improvements:** a running per-insider size history, and a static join to past 8-Ks for late Form 4 filings.
- **Human hand labels** for the 8-K sample, and joining the LLM event types into the alerts.
- **Other data** to catch cases Form 4 can't see, such as trading and options volume before big news.

# 8. Data sources and results

**Code repository:** https://github.com/Vanshika2021/insiderwatch

**Data sources** (all public):

| Source | Use |
|---|---|
| SEC Insider Transactions Data Sets (Form 3/4/5), 44 quarters 2015q1–2025q4 | Insider trades, owners, roles, footnotes |
| EDGAR quarterly form indexes | Every 8-K and 8-K/A, 2015–2025 |
| EDGAR bulk submissions | 8-K item codes |
| Stooq US daily prices | Closes and volumes for stocks and SPY |
| SEC CIK-to-ticker map | Linking companies to price series |
| Yahoo Finance (8 validated tickers) | Supplement for tickers missing from Stooq (Phase 5f) |
| EDGAR filing documents (300 8-Ks) | Text for the LLM labels (Phase 10) |

## 8.1 Architecture

Data lands in a read-only `raw/` zone on HDFS, is cleaned by Spark into silver tables and scored into gold tables, and feeds the analyses, the ML model, the dashboard export and the Kafka replay.

![InsiderWatch architecture](architecture.png){width=6.5}

## 8.2 Timing test

![Real insider timing vs 100 random-date placebos (Phase 5c)](../runs/phase5c_chart.png){width=5.6}

Real trades (blue line) match the direction of the following material 8-K 51.7% of the time. The 100 placebo runs cluster around 43–46% (clustered mean 44.2%).

## 8.3 The SEC cases

![Ontrak (left) and Comtech (right) case timelines (Phase 5f)](../runs/phase5f_cases.png){width=6.3}

**Terren Peizer (Ontrak).** InsiderWatch finds all 180 of his 2021 sale lots ($30.3M). The sales started one day after his 10b5-1 plan was adopted. He is caught only by the separate `review_young_plan` compliance flag, not as a strong alert: Ontrak has no price data in any source we could use, so its 8-Ks can't be scored as material.

**Comtech.** Ken Peterman made no Form 4 trades near the March 2024 news. **DWAC.** Bruce Garelick never reported a trade. Neither case can be caught from Form 4 data.

## 8.4 The dashboard

The Streamlit dashboard has five pages:

- **Overview:** headline counts and findings;
- **Search:** a company or insider, with each trade's score breakdown;
- **Company timeline:** prices, 8-Ks and insider trades on one chart;
- **Top alerts;**
- **Timing test:** the placebo result.

![Dashboard: Overview](../runs/dashboard/1_overview.png){width=4.6}

![Dashboard: Search (Ontrak sales, with the score breakdown of one trade)](../runs/dashboard/2_search.png){width=4.6}

![Dashboard: Company timeline](../runs/dashboard/4_company_timeline.png){width=4.6}

## 8.5 LLM labels for 8-Ks

A hosted model labelled 300 sampled 8-Ks with an event type, a sentiment, a materiality call and a one-line summary. The model answered as `gemini-3.5-flash-lite`. The free tier meant the actual cost was $0; at paid prices the run would cost about $0.21.

The reference-label figures below are agreement between two models, not accuracy. The labels tag the type of event well, but they do not predict whether the stock will move.

| Check | Result |
|---|---|
| Event type vs SEC item codes (185 filings with a definite item type) | **93.0%** match: 100% of earnings filings, 97% of executive-change filings, 83% of 1.01 agreements |
| Event type vs Claude reference labels (75 filings) | 89.3% agreement, κ 0.87; always-majority baseline 25.3% |
| Sentiment vs reference labels | 84.0% agreement, κ 0.66; baseline 69.3% |
| Materiality vs reference labels | 82.7% agreement, κ 0.62; baseline 73.3% |
| Materiality vs the stock's actual move | 128 filings called material, of which 19 moved materially; 29 of 300 stocks moved materially |

