# InsiderWatch

InsiderWatch is a CS-GY 6513 (Big Data) course project that surveils insider trading using only public SEC data. It joins SEC Form 3/4/5 insider-transaction data sets, EDGAR quarterly form indexes and bulk company submissions with Stooq daily US prices and the SEC CIK-to-ticker map, covering 2015–2025 (44 quarters). It runs on NYU's Dataproc cluster with HDFS, Spark and Kafka.

## Architecture

Data flows from public sources into a read-only `raw/` layer on HDFS, then into cleaned **silver** tables and scored **gold** tables. From gold it goes on to the analysis write-ups, the ML model, the dashboard, and a live Kafka replay. Spark runs on YARN; the routine/opportunistic labels come from Hadoop Streaming MapReduce. A PNG for slides is in `docs/architecture.png` (source: `docs/architecture.mmd`).

```mermaid
flowchart LR
  subgraph SRC["Public sources"]
    direction TB
    F345["SEC Form 3/4/5 data sets<br/>44 quarters 2015–2025"]
    IDX["EDGAR form index<br/>(8-K filings)"]
    SUB["EDGAR submissions<br/>(8-K item codes)"]
    STQ["Stooq US daily prices"]
    TIK["SEC CIK → ticker map"]
    YF["Yahoo Finance<br/>(missing tickers, laptop)"]
  end

  subgraph RAW["HDFS raw/ (read-only, single copy)"]
    RAWD["form345/ · form_idx/ · submissions.jsonl<br/>stooq_us_daily.csv · company_tickers.json"]
  end

  subgraph SILVER["Silver: Spark on YARN"]
    direction TB
    ST["silver_trades<br/>1.25M open-market P/S trades"]
    SP["silver_prices<br/>17.3M daily closes"]
    SE["silver_events<br/>800k 8-Ks + items"]
    SPS["silver_prices_supplement"]
  end

  subgraph MR["MapReduce: Hadoop Streaming"]
    RL["routine labels<br/>210k insider-years"]
  end

  subgraph GOLD["Gold: Spark on YARN"]
    direction TB
    ER["event_returns<br/>8-K abnormal returns, material"]
    TR["trade_returns<br/>ar vs SPY / EW / market model"]
    PF["plan_flags · plan_age<br/>10b5-1 plans"]
    AL["alerts → alerts_v2<br/>rule_score + Isolation Forest ml_score"]
    SUPG["trade/event_returns_supplement"]
  end

  subgraph OUT["Analysis and serving"]
    direction TB
    AN["Analysis 5a–5f<br/>replication, placebo, 10b5-1, SEC cases<br/>runs/*.md"]
    ML["Phase 6 ML model<br/>GBT, time split"]
    EXP["export/dashboard<br/>Parquet"]
    DB["Streamlit dashboard<br/>Parquet or MongoDB"]
  end

  subgraph STREAM["Live replay"]
    direction TB
    PR["producer.py"]
    K[("Kafka<br/>iw-trades · iw-events")]
    CS["Spark Structured Streaming<br/>watch score → 8-K update"]
    SA["stream/alerts"]
  end

  F345 & IDX & SUB & STQ & TIK --> RAWD
  RAWD --> ST & SP & SE
  YF --> SPS
  ST --> RL
  SP --> ER & TR
  SE --> ER
  ST --> TR & PF
  RL --> AL
  ER & TR --> AL
  PF --> AL
  SPS --> SUPG
  AL --> AN & ML & EXP
  SUPG --> AN
  EXP --> DB
  ST & SE --> PR --> K --> CS --> SA
  RL & PF -. lookups .-> CS
```

| Layer | Tables | Built by |
|---|---|---|
| raw | SEC Form 3/4/5, EDGAR form index and submissions, Stooq prices, CIK-to-ticker map | `scripts/download_missing.sh`, `scripts/load_hdfs.sh` |
| silver | `silver_trades`, `silver_prices`, `silver_events`, `silver_prices_supplement` | `jobs/ingest_clean.py`, `jobs/build_events.py`, `jobs/prices_supplement.py` |
| MapReduce | `routine`, `routine_ps` | `jobs/mr/` (Hadoop Streaming) |
| gold | `event_returns`, `trade_returns`, `alerts`, `alerts_by_filing`, `plan_flags`, `plan_age`, `alerts_v2`, `*_returns_supplement` | `jobs/returns.py`, `jobs/alerts.py`, `jobs/analysis/plan_*.py`, `jobs/alerts_v2.py`, `jobs/prices_supplement.py` |
| serving | `export/dashboard/` → Streamlit app; Kafka topics → `stream/alerts` | `jobs/export_dashboard.py`, `dashboard/`, `jobs/stream/` |

## How the code works

The pipeline is a chain of Spark and MapReduce jobs. Each one reads the previous layer from HDFS and writes a new table, so any step can be rerun on its own. Every phase's method and results are written up in `runs/`.

| Phase | What the code does | Main code | Write-up |
|---|---|---|---|
| Load | Downloads the SEC and Stooq files (identifying itself to SEC, under 10 requests a second) and lays them out read-only under HDFS `raw/` | `scripts/download_missing.sh`, `scripts/load_hdfs.sh` | – |
| 1. Clean | Joins the Form 4 tables into one row per open-market purchase or sale, keeps the latest amendment, maps each company to a ticker, and flags prices that don't match the close | `jobs/ingest_clean.py`, `jobs/tickers.py` | `phase1.md` |
| 2. Routine labels | A Hadoop Streaming job groups trades by insider and labels each year routine, opportunistic or insufficient history from the three prior years | `jobs/export_mr_input.py`, `jobs/mr/` | `phase2.md` |
| 3. Events and returns | Builds every 8-K with its item codes, and measures each 8-K's and each trade's return minus the market's | `jobs/build_events.py`, `jobs/returns.py` | `phase3.md` |
| 4. Alerts | Links each trade to the company's next 8-K within 30 trading days; adds a rule score (event, timing, size, role, history, 10b5-1) and an Isolation Forest anomaly score | `jobs/alerts.py`, `jobs/alerts_v2.py` | `phase4.md` |
| 5. Analyses | Replication of routine vs opportunistic (5a–5b), the random-date placebo test (5c), 10b5-1 plans before and after 2023 (5d, 5e, 5g), SEC case lookups and fixes (5d, 5f), trading around earnings (5g) | `jobs/analysis/` | `phase5*.md` |
| 6. ML model | Predicts at filing time whether a favorable material 8-K follows, with a leak-free label and a time split | `jobs/analysis/phase6_model.py` | `phase6.md` |
| 7. Full run | Runs phases 1–4 for 2015–2025 on YARN | `scripts/run_full.sh` | `phase7.md` |
| 8. Streaming | Replays a month of filings through Kafka; Spark Structured Streaming scores each trade when it is filed and updates it when the 8-K's move is known | `jobs/stream/` | `phase8_kafka.md` |
| 9. Checks | Disk-usage (space) test, Iceberg vs Parquet, flag counts, returns after flagged trades | `scripts/space_test.sh`, `jobs/analysis/summary_counts.py`, `flag_returns.py`, `iceberg_test.py` | `phase9_checks.md` |
| 10. LLM labels | Samples 300 8-Ks, downloads their text from EDGAR, labels each with a hosted LLM and compares the labels with SEC item codes, reference labels and the stock's move | `jobs/llm/` | `phase10_llm.md` |
| Serving | Exports a slim copy of the scored trades, 8-Ks and prices for a Streamlit dashboard | `jobs/export_dashboard.py`, `dashboard/` | `dashboard/README.md` |

## HDFS layout

All raw data lives under `/user/va2652_nyu_edu/insider/raw/`:

| Path | Contents |
|---|---|
| `zips/` | Original downloads: 44 `YYYYqN_form345.zip`, `submissions.zip`, `d_us_txt.zip` |
| `form345/<YYYYqN>/` | 8 TSVs per quarter: `SUBMISSION`, `REPORTINGOWNER`, `NONDERIV_TRANS`, `NONDERIV_HOLDING`, `DERIV_TRANS`, `DERIV_HOLDING`, `FOOTNOTES`, `OWNER_SIGNATURE` |
| `form345_docs/<YYYYqN>/` | SEC metadata `.json` and readme `.htm` for each quarter (kept apart so `form345/*/*.tsv` globs see only TSVs) |
| `form_idx/` | 44 EDGAR full-index files, `form_YYYY_QTRn.idx` |
| `submissions/submissions.jsonl` | All EDGAR submissions JSON files as one JSON Lines file (one compact object per line, plus a `_file` field with the source file name) |
| `stooq/stooq_us_daily.csv` | All Stooq US daily price files combined. Stooq's `<TICKER>` column is kept as is, with `market` (e.g. `nasdaq stocks`) and `source_file` (e.g. `aapl.us.txt`) added |
| `tickers/company_tickers.json` | SEC CIK-to-ticker map |

## Kafka live replay (Task D)

`jobs/stream/producer.py` replays one month of Form 4 trades, and the 8-Ks that follow them, into Kafka topics `iw-trades-<netid>` and `iw-events-<netid>`. `jobs/stream/consumer.py` (Spark Structured Streaming) gives each trade a live watch score when it is filed. It updates the score when a later 8-K's move is known, and writes to `shared/full/stream/alerts`. `jobs/stream/compare_batch.py` compares the live scores with `gold/alerts_v2`.

```bash
scripts/run_kafka_demo.sh <netid> 2025-03 10      # fresh topics + tmux window (consumer top, producer bottom)
tmux attach -t iw-kafka
```

Method, why the live score differs from the batch `rule_score`, and results: `runs/phase8_kafka.md`.

## Scripts

- `scripts/download_missing.sh`: downloads any missing source files into `~/sec_zips`. It identifies itself to SEC with a User-Agent header and stays under 10 requests per second.
- `scripts/load_hdfs.sh`: loads `~/sec_zips` into the HDFS layout above (run it inside tmux).
- `scripts/submissions_to_jsonl.py`: streams `submissions.zip` into JSON Lines. It is used by `load_hdfs.sh`.
- `scripts/stooq_combine.py`: streams `d_us_txt.zip` into one CSV. It is used by `load_hdfs.sh`.

## Jobs

- `jobs/ingest_clean.py`: builds `silver_trades` and `silver_prices` (see `SCHEMA.md`). To test it on the master:

  ```bash
  spark-submit --master 'local[4]' --deploy-mode client --driver-memory 1600m \
    --conf spark.sql.shuffle.partitions=16 --py-files config.py \
    jobs/ingest_clean.py --quarters 2025q4 --tables trades
  ```

  Use `--tables prices` to build the price table, and `--quarters 2021q1,...,2025q4` for several quarters (read together so amendments match across quarters).
- `jobs/export_mr_input.py`: writes the slim `owner_cik  year  month` TSV to `insider/shared/mr_input/` (same `spark-submit` flags).
- `jobs/mr/mapper.py`, `jobs/mr/reducer.py`: Hadoop Streaming job that labels insider-years routine, opportunistic or insufficient_history. Run it from `jobs/mr/`:

  ```bash
  S=/user/va2652_nyu_edu/insider/shared; hdfs dfs -rm -r -f $S/routine
  mapred streaming -D mapreduce.job.reduces=4 -files mapper.py,reducer.py -cmdenv MIN_YEAR=2021 \
    -input $S/mr_input/part-* -output $S/routine -mapper "python3 mapper.py" -reducer "python3 reducer.py"
  ```

  Spot-check the scripts without the cluster: `cat in.tsv | python3 mapper.py | sort | python3 reducer.py`.
- `jobs/tickers.py`: shared CIK-to-ticker picking (ship it with `--py-files config.py,jobs/tickers.py`).
- `jobs/build_events.py`: builds `silver_events` (8-K and 8-K/A filings with item codes) from `form_idx` and `submissions`.
- `jobs/returns.py`: builds `gold/event_returns` and `gold/trade_returns` (abnormal returns vs SPY). `--tables trades` needs YARN: `--master yarn --deploy-mode client --driver-memory 1g --executor-memory 4g --num-executors 4`.
- `jobs/alerts.py`: builds `gold/alerts` (trade → next 8-K link, routine label, winsorized returns, `rule_score` and Isolation Forest `ml_score`). It needs scikit-learn, pandas and pyarrow, which the cluster lacks. Install them once into your home directory on the master, then run on YARN:

  ```bash
  python3 -m pip install --target ~/iw_pylibs numpy==1.26.4 pandas==2.2.3 pyarrow==17.0.0 scipy==1.13.1 scikit-learn==1.5.2
  (cd ~/iw_pylibs && zip -qr ~/iw_pylibs.zip .)
  PYTHONPATH=~/iw_pylibs spark-submit --master yarn --deploy-mode client --driver-memory 1g \
    --executor-memory 4g --num-executors 4 --archives ~/iw_pylibs.zip#pylibs \
    --conf spark.executorEnv.PYTHONPATH=pylibs --py-files config.py,jobs/returns.py jobs/alerts.py
  ```
- `jobs/analysis/phase6_model.py`: Phase 6 trade-time model (logistic regression and GBT, time split) to `shared/full/gold/phase6/`. Run it with `scripts/run_phase6.sh` on the master. `jobs/analysis/phase6_check.py` adds concentration and per-cluster metrics, and `jobs/analysis/phase6_chart.py` draws the chart. Results are in `runs/phase6.md`.
- `jobs/analysis/phase5g_earnings.py`, `jobs/analysis/phase5g_plan_returns.py`: Phase 5g, trading around earnings (blackout windows) and 10b5-1 plan trades before vs after 2023 (timing and post-trade returns). Run with `scripts/run_phase5g.sh` on the master; results are in `runs/phase5g.md`.
- `jobs/analysis/summary_counts.py`, `jobs/analysis/flag_returns.py`, `jobs/analysis/iceberg_test.py`: Phase 9: flag counts per company / year / event type / role (`gold/summary_counts`), returns after flagged vs other trades, and Iceberg (runtime package) vs Parquet size and read time. Run with `scripts/run_eval.sh`; `scripts/space_test.sh` is the disk-usage (space) test. Results: `runs/phase9_checks.md`.
- `jobs/llm/`: Phase 10, LLM labels for a stratified sample of 300 8-Ks (event type, sentiment, materiality, summary) with the Gemini API, checked against SEC item codes, blind reference labels and the stock's move. Run one step at a time with `scripts/run_llm_labels.sh`; results in `runs/phase10_llm.md`.
- `jobs/checks/alerts_summary.py`: score distributions, top 20 by each score, top-500 overlap.
- `jobs/checks/returns_verify.py`: recomputes sample returns by hand and summarizes the gold tables.
- `jobs/checks/routine_summary.py`: label counts per year for `routine/`, a Spark SQL recomputation of the reducer rule, and example insiders.
- `jobs/checks/price_coverage.py`: `silver_prices` coverage per ticker and the trade-to-price match rate.

## Tests

Unit tests run locally with pytest and a local Spark session. They need no cluster and no HDFS data:

```bash
python3 -m venv ~/.venvs/iw && ~/.venvs/iw/bin/pip install -r tests/requirements.txt   # needs Java 17 or 21
~/.venvs/iw/bin/pytest -q tests/
```

| File | What it checks |
|---|---|
| `tests/test_mr.py` | `jobs/mr/` mapper and reducer, run as subprocesses like Hadoop Streaming: routine / opportunistic / insufficient_history, `MIN_YEAR` from the environment, new insiders, gaps in history, bad input lines |
| `tests/test_returns.py` | `jobs/returns.py`: SPY trading calendar and day 0 (weekends roll forward), `ret_k` / `ar_k` for trade (base day 0) and event (base day −1) windows, null on a missing close, EW index filters and chaining, market-model alpha / beta |
| `tests/test_alerts.py` | `jobs/alerts.py`: each `rule_score` part, the 0–100 clamp, ML features, winsorizing |
| `tests/test_alerts_v2.py` | `jobs/alerts_v2.py`: `plan`, `young_plan` (< 90 days), `materiality_unknown` and its neutral weight, the v2 discount / young-plan points, `strong_alert` |
| `tests/test_phase5g.py` | `jobs/analysis/phase5g_*.py`: 2.02 earnings dates, earnings calendar and windows, plan groups and the 2023-02-27 split, null-safe winsorizing, the joint insider / issuer bootstrap |
| `tests/test_eval.py` | `jobs/analysis/summary_counts.py`, `flag_returns.py`: flag definitions, event-type dimension, company label by CIK, counts, signed returns |
| `tests/test_llm_labels.py` | `jobs/llm/`: EDGAR index parsing, HTML to text, input building, sampling, label validation, the reference-label reader, cache and User-Agent (no network) |
| `tests/test_phase6.py` | `jobs/analysis/phase6_model.py`: the label rule and its 1–30 trading-day window, 8-K history counted only once known, price features ending the day before the trade, and a ban on post-trade features |
| `tests/test_plan_age.py` | `jobs/analysis/plan_age.py` date parser: the 10 examples in `runs/phase5e.md`, every date format, adopted / modified / dropped keywords, the 100-character window, the known "election made on" miss |

`jobs/alerts_v2.py` was refactored for testing (`add_plan_columns`, `unknown_event_weight`, `rescore_v2`); its output is unchanged.

## Full 2015–2025 run

`scripts/run_full.sh` runs the whole pipeline for 2015q1–2025q4 on YARN. It sets `IW_RUN=full`, which makes `config.py` move every silver, gold, MapReduce input and routine path to `insider/shared/full/` and sets `MIN_YEAR` to 2015. The 2021–2025 outputs in `insider/shared/` are left alone.

Run it on the master from `~/insiderwatch` (after building `~/iw_pylibs.zip`):

```bash
nohup scripts/run_full.sh > /dev/null 2>&1 &    # or scripts/run_full.sh 5 to resume from step 5
cat ~/iw_full_logs/status                       # per-step timings; logs in ~/iw_full_logs/
```

The steps:

| Step | Job |
|---:|---|
| 0 | Copy `silver_prices` and `silver_events` into `full/silver/` |
| 1 | `ingest_clean` (trades) |
| 2 | `export_mr_input` |
| 3 | MapReduce, `MIN_YEAR=2015` |
| 4 | `routine_summary` |
| 5–6 | `returns` (events, then trades) |
| 7 | `alerts` |
| 8 | `alerts_summary` |
| 9 | HDFS sizes |

Run results are in `runs/`.

Two cluster quirks matter for the Spark jobs. First, each user on the master is capped at 3 GiB of memory, so a larger driver gets killed (exit 137). Second, the default deploy mode is `cluster`, so `--deploy-mode client` must be given explicitly.

## Dashboard (Task C)

`jobs/export_dashboard.py` writes a slim export of `gold/alerts_v2`, the linked 8-Ks and prices to `shared/full/export/dashboard/`. It is new files only. `dashboard/` is a Streamlit app with five pages: search, company timeline, top alerts, the timing (placebo) test, and an overview. It reads the export as Parquet, or from MongoDB.

```bash
# cluster
IW_RUN=full spark-submit --master yarn --deploy-mode client --driver-memory 1g --executor-memory 4g \
  --num-executors 4 --py-files config.py jobs/export_dashboard.py
hdfs dfs -get -f /user/va2652_nyu_edu/insider/shared/full/export/dashboard ~/iw_dashboard_export
# laptop
dashboard/fetch_export.sh && dashboard/run.sh      # http://localhost:8501
```

See `dashboard/README.md`. Screenshots are in `runs/dashboard/`.

## Testing without the cluster

`tests/fake_lake.py` builds a small fake data lake with the real table layouts. Point `config.py` at it with `IW_HDFS_HOME=file:///tmp/iw_lake` (unset on the cluster). The real jobs then run on it with `spark-submit --master 'local[2]'`. See `tests/README.md`.
