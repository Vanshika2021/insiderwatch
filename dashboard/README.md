# InsiderWatch dashboard (Task C)

A Streamlit app to search a company or insider and see their trades, scores, linked 8-Ks and returns.

| Page | What it shows |
|---|---|
| **Overview** | Headline counts, the main findings, trades and strong alerts per year |
| **Search** | Ticker / company / insider search → trade table with rule score, ML score, plan flag, next 8-K and returns. Click a row to see how its rule score adds up |
| **Company timeline** | Price line, 8-K filings (gold = material move) and every insider trade (sized by $, colored by rule score, strong alerts outlined) on one chart, plus who traded in the window. Useful for cases like Comtech, where the person in the case never filed a Form 4 but other insiders did |
| **Top alerts** | Filings ranked by rule score / ML score, v2 or v1 scoring, with filters |
| **Timing test** | The Phase 5c placebo result (51.7% vs 44.2%) with its charts, and the 2023 10b5-1 rule effect |

Every alert is labelled **"worth review"**. It is never shown as evidence of wrongdoing.

## Run it (one command)

```bash
dashboard/run.sh
```

The first run creates `dashboard/.venv` and installs `requirements.txt`. The app opens at http://localhost:8501. It reads the export from `dashboard/data/`. To read another folder, set `IW_DASH_DATA=/path/to/export`.

## Get the data (once)

1. **On the cluster**, from `~/insiderwatch`, build the export. It reads `gold/alerts_v2`, `trade_returns`, `silver_trades`, `silver_events` and `silver_prices`, and writes new files only, to `shared/full/export/dashboard/`:

   ```bash
   IW_RUN=full spark-submit --master yarn --deploy-mode client --driver-memory 1g \
     --executor-memory 4g --num-executors 4 --py-files config.py jobs/export_dashboard.py
   hdfs dfs -get -f /user/va2652_nyu_edu/insider/shared/full/export/dashboard ~/iw_dashboard_export
   ```

   By default it keeps **every** trade (all 1.2M), and it prints the file sizes. If the trades file is over about 150 MB, rerun with `--sample-frac 0.3`. Every strong alert (v1 or v2), every trade with a rule score of 50 or more, and every trade of the SEC-case tickers (OTRK, CMTL, DWAC, DJT) is always kept. The Overview page says when the export is a sample.

   Prices are daily for tickers with a strong alert or a case ticker, and weekly for the rest. That keeps the file small.

   When Rithwik's Phase 5f tables exist, the export uses them too:
   - `silver_prices_supplement` adds Yahoo closes for tickers Stooq lacks.
   - `event_returns_supplement` fills in missing 8-K returns and materiality.
   - `campaign_alerts` / `campaign_lots` add each trade's campaign ($ total and lots) and the separate `review_young_plan` flag.

   The app shows that flag as its own "Review: young plan + large campaign" status, kept apart from strong alerts as `runs/phase5f_cases.md` recommends. It is the only flag that surfaces Peizer (Ontrak).

2. **On your laptop**, copy the export into `dashboard/data/`:

   ```bash
   dashboard/fetch_export.sh
   ```

## Optional: MongoDB backend

The proposal used MongoDB as the serving store. The app runs on Parquet by default, which needs no setup. To use Mongo instead:

```bash
docker run -d --name iw-mongo -p 27017:27017 mongo:7
dashboard/.venv/bin/python dashboard/load_mongo.py      # loads trades / events / prices / meta, with indexes
IW_BACKEND=mongo dashboard/run.sh
```

`store.py` has one class for each backend, with the same methods. Both were checked to return identical results on a test export.

## Screenshots

With the app running:

```bash
dashboard/.venv/bin/pip install playwright && dashboard/.venv/bin/python -m playwright install chromium
dashboard/.venv/bin/python dashboard/screenshots.py --search OTRK --timeline CMTL
```

This saves five PNGs to `runs/dashboard/`.

## Testing without the cluster

`tests/fake_lake.py` builds a small fake data lake with the real table layouts. The real pipeline jobs and the export can run on it locally (see `tests/README.md`).
