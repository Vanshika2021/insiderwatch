# InsiderWatch: presentation outline (15 minutes in total)

Slides: `docs/final_presentation.pptx` (7 slides, at most 5 minutes; each slide's speaker notes start with its target time and speaker). Rubric: live demo 10 points, presentation 5, Q&A 5, so the demo and Q&A get the rest of the slot.

## Timing

| Time | Slide | Speaker |
|---|---|---|
| 0:00–0:20 | 1. Title and team: who built what | Vanshika Agrawal |
| 0:20–1:00 | 2. Problem and objectives | Rithwik Amajala |
| 1:00–2:00 | 3. Architecture and data at scale | Vanshika Agrawal |
| 2:00–3:00 | 4. Key results: timing test, alerts, SEC cases | Rithwik Amajala |
| 3:00–3:40 | 5. Add-ons: live streaming and LLM labels | Deeksha Ravishankar |
| 3:40–4:20 | 6. Challenges and changes from the proposal | Deeksha Ravishankar |
| 4:20–4:30 | 7. "Live demo" divider | Deeksha Ravishankar |
| 4:30–10:30 | **Live demo** (dashboard, then Kafka) | Deeksha Ravishankar (suggested; agree as a team) |
| 10:30–15:00 | Questions (see `docs/qa_crib_sheet.md`) | everyone |

Every NYU NetID on the title slide must be present at the demo slot. Results cut from the slides (trading around earnings, the 10b5-1 analysis, the ML model, replication, storage tests) are in the report's section 5 and in the crib sheet, for Q&A.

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

## Live demo (about 6 minutes)

### Dashboard (about 4 minutes)

| Order | What to show | Project goal it shows |
|---|---|---|
| 1. **Overview** | Headline counts (1.2M trades, 8,758 companies, 3,176 strong alerts) and "What we found". Point out that alerts are labelled "worth review" | Serve and evaluate; the honest framing |
| 2. **Search: type `OTRK`** and remove "Buys (P)" so only sales show; click a row | Peizer's 180 Ontrak sales, the "Review: young plan + large campaign" status, and the score breakdown of one trade (event, timing, size, role, history, 10b5-1) | Link and score: every score is explainable; the SEC-case check |
| 3. **Open this company's timeline** (link on the search page) | Price line, 8-K filings (gold = material move) and every insider trade on one chart | Link trades to company events |
| 4. **Top alerts** | Filings ranked by rule score / ML score, v2 vs v1, with filters | Flag and rank suspicious trades |
| 5. **Timing test** | 51.7% vs 44.2%, the placebo histogram and the breakdowns | Test whether insiders beat chance |

### Kafka live replay (about 2 minutes)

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
| Mention the batch check (slide 5): 93.6% of live scores equal the batch score; 36 of 37 batch alerts crossed live | Live and batch agree |

Afterwards: Ctrl-C the consumer, then `tmux kill-session -t iw-kafka`.

## Backup plan

| If this fails | Do this |
|---|---|
| The dashboard won't start or is slow | Show `runs/dashboard/1_overview.png` → `2_search.png` → `4_company_timeline.png` → `3_top_alerts.png` → `5_timing_test.png` in that order, with the same narration |
| The search or timeline page errors | Same screenshots for that page only; keep the live app for the rest |
| The cluster or SSH is down, or Kafka doesn't start within 2 minutes | Play `runs/phase8_kafka_demo.gif` (a 1-minute recording of the real cluster run, 10,449 trades in 328 s) and point back to slide 5's numbers |
| The projector shows the laptop badly | Present from the PDF export of the slides; the speaker notes are in the .pptx |
| Time runs short | Skip "Top alerts" in the dashboard and go straight to the Kafka part |
| Slides run long | Drop the bullets on slide 6 and say only the four changes from the proposal |
