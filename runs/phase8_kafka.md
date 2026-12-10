# Phase 8: Kafka live replay

## Summary in plain English

- **What it does.** One month of 2025 Form 4 trades is replayed through Kafka in filing order, sped up so that one simulated day takes 10 seconds. The 8-Ks that follow those trades are replayed too. A Spark Structured Streaming job scores each trade **as soon as it is filed**, then **updates the score** when a later 8-K turns out to move the stock.
- **What you see.**
  - A `WATCH` line when a trade arrives with a high filing-time score (officer, unusually large, opportunistic pattern, young 10b5-1 plan).
  - An `ALERT` line when an 8-K that arrives later lifts the trade over 70. Like everywhere in InsiderWatch, these mean "worth review", not wrongdoing.
- **Why the live score differs from the batch `rule_score`.** At filing time the 8-K part of the score does not exist yet:
  - `rs_event` (up to 40 points) and `rs_proximity` (up to 15) depend on an 8-K filed up to 30 trading days *after* the trade, and on that 8-K's 5-day stock move.
  - So the live **watch score** can only use the other parts: role, size, trading pattern and 10b5-1 plan. Those are worth at most 50 points, so **no trade can reach the batch alert line (70) when it is filed**.
  - The score catches up only when the 8-K's move is known. That is about 5 trading days after the 8-K, so typically 2–6 weeks after the trade.
  - Batch scoring looks back with full hindsight. The stream shows what a reviewer could actually have known, and when.

## Pipeline

```
silver_trades (month M, by filing date) ──► producer.py ──► Kafka iw-trades-<netid> ──┐
silver_events + event_returns (M .. M+45d) ─► producer.py ──► Kafka iw-events-<netid> ──┤
                                                                                         ▼
                        consumer.py (Spark Structured Streaming, YARN, client mode)
   query "filing": trades ⋈ static lookups ──► watch_score ──► console WATCH + stream/alerts/update_type=filing
   query "8k":     trades ⋈ events (stream-stream join, watermarks) ──► updated score ──► console ALERT + stream/alerts/update_type=8k
                        compare_batch.py: live vs gold/alerts_v2 ──► results table below
```

| Piece | File | Notes |
|---|---|---|
| Producer | `jobs/stream/producer.py` | Spark reads the month and collects it to the driver (~10k trades). Publishes JSON keyed by issuer CIK with `kafka-python-ng`, falling back to `kafka-console-producer.sh` |
| Consumer | `jobs/stream/consumer.py` | Two streaming queries with `foreachBatch` sinks. Checkpoints in `shared/full/stream/_checkpoints/` |
| Check | `jobs/stream/compare_batch.py` | Compares with `gold/alerts_v2` and rewrites the results block below |
| Runner | `scripts/run_kafka_demo.sh` | Creates fresh topics and opens a tmux window: consumer on top, producer below |

### Message timing

- **Trades** are published on their **filing date**, not their trade date. Form 4s are due within 2 business days, and nobody outside the company can see a trade before it is filed.
- **8-Ks** are published **7 calendar days (about 5 trading days) after their filing date** (`--reaction-lag-days`).
  - The 8-K's text is public on the filing day. But whether it was *material* (|ar_5| ≥ 16.6%) is only known after the 5-day window closes.
  - Publishing it earlier would let the stream use a stock move before it happened.
- The 8-K replay runs to 45 days after the month, so 8-Ks that follow trades from late in the month still arrive.

### Live score (same weights as `gold/alerts_v2`, see `SCHEMA.md`)

| Part | Known at filing? | Live source |
|---|---|---|
| `rs_role` (0–15) | Yes | The trade message (`owner_role`) |
| `rs_history` (−10 to +15) | Yes | `routine/` label for (insider, year). The label only uses the 3 prior years |
| `rs_size` (0–15) | Yes, approximately | Insider's median $ trade **before the replayed month**, from `silver_trades` |
| `rs_10b5_1` (−15 / 0), `rs_young_plan` (+5) | Yes | Checkbox in the message; footnote plan and plan age from `gold/plan_flags` / `gold/plan_age` |
| `rs_event` (0 / 2.88 / 10 / 40) | **No**: needs the next 8-K and its 5-day move | The stream-stream join, when the 8-K arrives |
| `rs_proximity` (0–15) | **No**: needs the next 8-K's date | The stream-stream join (trading days on SPY's calendar) |
| `ml_score` | **No**: its features include the 8-K | Not computed live. So "strong alert" (rule ≥ 70 and ML ≥ 95) is a batch-only label |

**The join.**
- It matches the trade's issuer with the 8-K's filer CIK, for 8-Ks filed 1–30 trading days after the trade, as `jobs/alerts.py` does.
- Each matching 8-K produces one update row.
- `compare_batch.py` then applies the batch rule for picking one 8-K (nearest material one, else nearest) before comparing.
- **Watermarks:** 60 days on trades and 10 days on 8-Ks, with a time-range join condition. Spark can therefore drop a trade from the join state once no 8-K can still match it.

### Known differences from batch

1. **8-K parts arrive late by design.** This is the point of the demo, explained above.
2. **Insider size history is frozen at the start of the month.**
   - Batch `insider_median_value` uses every earlier trade, including ones earlier in the same month.
   - The live lookup is built once, when the stream starts.
   - So an insider's 2nd, 3rd … trade of the month can score a few `rs_size` points differently. In the local test this was the *only* part that differed.
   - A stateful running median (`applyInPandasWithState`) would close this gap, at the cost of more state.
3. **Plan footnotes come from a lookup on the trade's key.** That works for a replay of historical filings. A truly live system would have to parse the footnote text from the filing itself (as `jobs/analysis/plan_flags.py` does in batch).
4. **No ML score live** (see the table above).
5. **Late Form 4 filings.** When a trade is reported weeks or months late, the 8-Ks between the trade and the filing are already public when the trade arrives. The replay only streams 8-Ks from the month onward, so those links are missed live. A static lookup of past 8-Ks at filing time would fix this (see the results).

## How to run

```bash
# on the cluster, from ~/insiderwatch
scripts/run_kafka_demo.sh <netid> 2025-03 10      # fresh topics + tmux window
tmux attach -t iw-kafka                           # watch / screen-record; Ctrl-B D to detach
# after the producer prints "done" and the last ALERT lines appear: Ctrl-C the consumer, then
IW_RUN=full spark-submit --master yarn --deploy-mode client --driver-memory 1g --py-files config.py \
  jobs/stream/compare_batch.py --md runs/phase8_kafka.md
```

**For a 1–2 minute recording,** use `--seconds-per-day 2`. Alternatively, start the producer at a busy stretch with `--start-day 3 --max-days 40`.

## Local test (no cluster)

On the fake data lake from `tests/fake_lake.py`, run with `producer.py --sink files:<dir>` and `consumer.py --source files:<dir>`. Spark's file stream stands in for Kafka; everything else is the same code. The replay covered 57 trades and 16 8-Ks over 81 simulated days at 1 s/day:

- WATCH lines appeared as trades were filed, and ALERT lines appeared when material 8-Ks arrived 12–27 trading days later. One example: watch score 15 → 60 for an officer buy before an 8-K with a +34.6% 5-day move.
- `compare_batch.py` against the batch `alerts_v2` built from the same fake data:
  - The same linked 8-K as batch for **100%** of trades.
  - `rs_event` and `rs_proximity` identical for **100%**.
  - The final score identical (±0.5) for **81%**. All of the differences come from `rs_size` (difference 2 above), with a mean absolute difference of 0.28 points.
  - Live alerts = batch alerts at the test threshold (4 / 4).

## Results on the cluster

The table below is written by `compare_batch.py` after the cluster run.

<!-- RESULTS:START -->
Run on 2026-12-10 on the NYU cluster (YARN, client mode) by dr3956: `scripts/run_kafka_demo.sh dr3956 2025-03 4`. Trades filed in March 2025 and the 8-Ks up to mid-May were replayed at 4 s per simulated day: **10,449 trades and 16,434 8-Ks in 328 s**. Then `compare_batch.py` ran against `gold/alerts_v2`.

| Check | Value |
|---|---:|
| Trades streamed (filing rows) | 10,449 |
| … also in batch `alerts_v2` (compared) | 10,269 |
| Stream rows by type | filing 10,449, 8k 9,835 |
| Final live score = batch rule_score (±0.5) | **9,610 (93.6%)** |
| Filing-time parts = batch parts without the 8-K (±0.5) | 8,980 (87.4%) |
| Same linked 8-K as batch (or none in both) | **10,140 (98.7%)** |
| Mean absolute score difference | 0.35 points |
| Live alerts (score ≥ 70) / batch rule_score ≥ 70 / both | **36 / 37 / 36** |
| Batch strong alerts in this month / reached the live alert line | **26 / 25** |
| Trades with watch_score ≥ 35 at filing | 223 (2.2%) |
| Median days from trade filing to its 8-K update | 18 (n = 5,673) |
| Trades where `rs_size` differs | 580 (5.6%) |
| Trades where `rs_role` differs | 0 (0.0%) |
| Trades where `rs_history` differs | 0 (0.0%) |
| Trades where `rs_10b5_1` differs | 0 (0.0%) |
| Trades where `rs_young_plan` differs | 0 (0.0%) |
| Trades where `rs_event` differs | 56 (0.5%) |
| Trades where `rs_proximity` differs | 129 (1.3%) |

**What this shows**

- **The live system reaches the same conclusions as the batch job, just later.**
  - 36 of the 37 trades that batch scores ≥ 70 also crossed 70 live, with no false extras.
  - 25 of the 26 batch strong alerts in March reached the live alert line.
  - The typical wait is **18 days** from the Form 4 filing to the 8-K update. That is the 8-K arriving, plus the 5 trading days needed to see its move.
- **Where the scores differ, and why**
  - **Size (580 trades).** Insider history is frozen at the start of the month (difference 2 above).
  - **8-K parts (56 / 129 trades).** These are mostly **late Form 4 filings**. The largest gaps are trades from 2024 that were only reported in March 2025 (e.g. FUNC lots dated 2024-07-16 and 2025-01-16).
    - Batch links them to an 8-K filed after the *trade*. But that 8-K was already public before the Form 4 was *filed*, so the replay never sends it.
    - A real deployment should also look up past 8-Ks (a static join) for trades reported late. See difference 5.
- **What filings look like at filing time.** At filing, only 2.2% of trades reach a watch score of 35, and none can reach 70 (the maximum without the 8-K is 50). The score becomes decisive only when the news arrives.

**Two problems found and fixed on the cluster**

Both are in the current code.
1. **The consumer was killed for memory** (3 GiB per-user cap on the master), with a Spark producer running next to it. The producer now saves the month to a file with Spark first, then publishes from it with plain Python.
2. **The driver thrashed in garbage collection.** It re-broadcast the full 10b5-1 plan lookup (1.25M rows) on every micro-batch. The lookup is now limited to trades from 400 days before the month (134,712 rows).

![Live replay: WATCH lines at filing, ALERT lines when a material 8-K arrives](phase8_kafka_demo.gif)

The GIF above is a 1-minute stop-motion of the run, made from browser screenshots of the SSH session. An MP4 version is on the shared Drive.
<!-- RESULTS:END -->

