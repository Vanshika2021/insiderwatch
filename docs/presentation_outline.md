# InsiderWatch: presentation outline (15 minutes in total)

Slides: `docs/final_presentation.pptx` (12 slides; the talking points are in each slide's speaker notes). Rubric: live demo 10 points, presentation 5, Q&A 5, so the demo gets the most time.

## Timing

| Time | Section | Slides | Speaker |
|---|---|---|---|
| 0:00–0:30 | Title, the question | 1 | Vanshika |
| 0:30–1:00 | Team: who built what | 2 | Vanshika |
| 1:00–1:45 | Objectives | 3 | Vanshika |
| 1:45–2:45 | Architecture | 4 | Vanshika |
| 2:45–3:45 | Data at scale (Phases 1–3, 7) | 5 | Vanshika |
| 3:45–5:00 | Alerts and the timing test (Phases 4, 5c) | 6 | Vanshika |
| 5:00–6:00 | What the trades say (Phases 5a, 5b, 5g) | 7 | Vanshika |
| 6:00–7:00 | SEC cases and the trade-time model (Phases 5d, 5f, 6) | 8 | Rithwik |
| 7:00–8:00 | Live scoring and LLM labels (Phases 8, 10) | 9 | Deeksha |
| 8:00–12:30 | **Live demo** | 10 | Deeksha (dashboard), Deeksha (Kafka) |
| 12:30–13:00 | Challenges and changes vs the proposal | 11 | Rithwik |
| 13:00–15:00 | Questions | 12 | everyone (see `docs/qa_crib_sheet.md`) |

The speaker column is a suggestion. Change it as you like, but every NYU NetID on the title slide must be present at the demo slot.

## Before the slot (about 15 minutes ahead)

1. **Laptop: start the dashboard.** The export is already in `dashboard/data/`. If it's missing, run `dashboard/fetch_export.sh` first.

   ```bash
   cd ~/insiderwatch
   dashboard/run.sh            # http://localhost:8501; first start builds dashboard/.venv
   ```

   Open http://localhost:8501 and click through every page once. The first load reads the 129 MB trades file; after that, pages are cached and fast.
2. **Cluster: SSH in and attach the cluster terminal** in a second window (`gcloud compute ssh nyu-dataproc-m --zone us-central1-f`, then `cd ~/insiderwatch`). If `gcloud` asks to re-authenticate, run `gcloud auth login` first.
3. **Decide on the Kafka run (team decision).** `scripts/run_kafka_demo.sh` starts the consumer with `--reset`. That **deletes and rewrites `shared/full/stream/alerts` and its checkpoints**, the output of Deeksha's recorded run. Its results are already in `runs/phase8_kafka.md`, so the report does not depend on it, but agree on it before running live. If you'd rather not touch it, use the backup GIF.
4. **Open the backups** in a third window: `runs/dashboard/*.png` and `runs/phase8_kafka_demo.gif`.

## Live demo (about 4.5 minutes)

### Dashboard (about 3 minutes)

| Order | What to show | Project goal it shows |
|---|---|---|
| 1. **Overview** | Headline counts (1.2M trades, 8,758 companies, 3,176 strong alerts) and "What we found". Point out that alerts are labelled "worth review" | Serve and evaluate; the honest framing |
| 2. **Search: type `OTRK`** and remove "Buys (P)" so only sales show; click a row | Peizer's 180 Ontrak sales, the "Review: young plan + large campaign" status, and the score breakdown of one trade (event, timing, size, role, history, 10b5-1) | Link and score: every score is explainable; the SEC-case check |
| 3. **Open this company's timeline** (link on the search page) | Price line, 8-K filings (gold = material move) and every insider trade on one chart | Link trades to company events |
| 4. **Top alerts** | Filings ranked by rule score / ML score, v2 vs v1, with filters | Flag and rank suspicious trades |
| 5. **Timing test** | 51.7% vs 44.2%, the placebo histogram and the breakdowns | Test whether insiders beat chance |

### Kafka live replay (about 1.5 minutes)

Start it about 2 minutes before this part; the producer waits 75 s for the consumer:

```bash
cd ~/insiderwatch
scripts/run_kafka_demo.sh va2652 2025-03 2     # March 2025, 2 s per simulated day
tmux attach -t iw-kafka                        # consumer on top, producer below; Ctrl-B D to detach
```

| What to show | Project goal it shows |
|---|---|
| `WATCH` lines appear as Form 4s are "filed", with the live watch score | Stream: score trades as they arrive |
| `ALERT` lines appear later, when an 8-K's 5-day move lifts a trade over 70 | The score uses only what was known at the time |
| Mention the batch check: 93.6% of live scores equal the batch score; 36 of 37 batch alerts crossed live | Live and batch agree |

Afterwards: Ctrl-C the consumer, then `tmux kill-session -t iw-kafka`.

## Backup plan

| If this fails | Do this |
|---|---|
| The dashboard won't start or is slow | Show `runs/dashboard/1_overview.png` → `2_search.png` → `4_company_timeline.png` → `3_top_alerts.png` → `5_timing_test.png` in that order, with the same narration |
| The search or timeline page errors | Same screenshots for that page only; keep the live app for the rest |
| The cluster or SSH is down, or Kafka doesn't start within 2 minutes | Play `runs/phase8_kafka_demo.gif` (a 1-minute recording of the real cluster run, 10,449 trades in 328 s) and read the results table from slide 9 |
| The projector shows the laptop badly | Present from the PDF export of the slides; the speaker notes are in the .pptx |
| Time runs short | Skip "Top alerts" in the dashboard and go straight to the Kafka part |
