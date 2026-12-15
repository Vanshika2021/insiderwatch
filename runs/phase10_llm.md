# Phase 10: LLM labels for 8-K filings (small scale)

## Summary in plain English

- **What it does.** A hosted LLM (Google Gemini, through its API) reads a stratified random sample of 300 8-K filings and labels each one:
  - `event_type`: earnings, M&A/agreement, exec change, financing, legal/regulatory, restructuring or other.
  - `sentiment`: likely effect on the stock (positive, negative or neutral).
  - `material`: yes or no.
  - A one-line `summary`.
- **How the labels are checked.**
  - **Blind reference labels.** A random 75 of the 300 are labelled on a sheet that shows no LLM answers, item codes or returns.
    The sheet was built for people to fill in; in this run it was labelled by Claude Opus 5.5.
  - **SEC item codes.** For example, item 2.02 should come out as earnings.
  - **Our own stock-reaction data.** The price-based `material` flag and the sign of the 5-day abnormal return, from `gold/event_returns`.
- **Why it is small.** The proposal planned to label all 800k 8-Ks with an open model on Ray/vLLM. The NYU Dataproc cluster has no GPU, so that is out:
  - A small CPU model would take about a minute per filing on the master, within the 3 GiB per-user cap.
  - Labelling every filing through an API would cost real money and take days under free-tier rate limits.
  - 300 filings is enough to check the labels against the SEC item codes and a set of reference labels. That is the check of the LLM labels the proposal asked for.
- **What it is not.** The labels are not joined into the alert score. They are keyed by `accession_number`, so they can be joined to `silver_events` and the trades later.

## Pipeline

```
silver_events + gold/event_returns ──► export_8k_list.py (Spark) ──► ~/iw_llm/8k_list.csv
     ──► sample_8ks.py (seed 6513) ──► runs/phase10_llm/sample_8ks.csv (300 rows)
     ──► fetch_8k_text.py (EDGAR, cached) ──► ~/iw_llm/texts.jsonl
     ──► label_8ks.py (Gemini, temperature 0, prompt_v1.txt) ──► runs/phase10_llm/llm_labels.{csv,parquet}
     ──► make_hand_sheet.py ──► runs/phase10_llm/hand_labels.csv (reference labels, filled in blind)
     ──► evaluate.py ──► results block below
```

| Piece | File | Notes |
|---|---|---|
| Export | `jobs/llm/export_8k_list.py` | Reads `silver_events` and `gold/event_returns`. Writes a CSV to `iw_llm/8k_list` in your own HDFS home. No shared table is touched |
| Sample | `jobs/llm/sample_8ks.py` | 60 per bucket: `earnings_2.02`, `agreement_1.01`, `exec_5.02`, `other_8.01` (8.01 with only 7.01/9.01) and `rest` (every other item mix). Each bucket is spread evenly over 2015–2025. Eligible filings: original 8-Ks (not 8-K/A) with item codes and a 5-day return |
| Download | `jobs/llm/fetch_8k_text.py` | Fetches the `-index.htm` page, the main 8-K document and EX-99.1 (else the first EX-99.x). Sends a User-Agent with a name and email, makes at most 5 requests a second (SEC allows 10), and backs off on 429/5xx. Every file is cached per accession |
| Text | `jobs/llm/llm_lib.py` | Strips HTML and drops the hidden inline-XBRL header. Removes the cover page (everything before the first `Item x.xx`) and the signature block. Keeps the first 4,000 characters of the 8-K and the first 6,000 of the press release, or 10,000 of the 8-K when there is no exhibit |
| Label | `jobs/llm/label_8ks.py` + `jobs/llm/prompt_v1.txt` | Gemini `generateContent` at temperature 0, with a JSON response schema whose enums are the allowed values. Every answer is validated again and bad answers are retried. Logs the requested model, the model version the API reports, the prompt hash and token counts. Resumable |
| Reference sheet | `jobs/llm/make_hand_sheet.py` | 75 random filings (seed 6514), shuffled. Shows the EDGAR link and, in a separate file, the exact text the model read |
| Check | `jobs/llm/evaluate.py` | Agreement per field (95% Wilson interval), Cohen's κ, an always-majority baseline, the event_type confusion matrix, agreement with item codes, and a comparison with the stock reaction |
| Runner | `scripts/run_llm_labels.sh` | One step per call: `export`, `sample`, `fetch`, `label`, `sheet`, `evaluate` |
| Tests | `tests/test_llm_labels.py` | Index parsing, HTML to text, truncation, sampling, label validation, reference-label reader, cache and User-Agent. No network |

## How to run (cluster master)

```bash
export IW_SEC_UA="NYU CS-GY6513 <netid>@nyu.edu"
scripts/run_llm_labels.sh export
scripts/run_llm_labels.sh sample
scripts/run_llm_labels.sh fetch
read -s GEMINI_API_KEY && export GEMINI_API_KEY     # the key is never written to a file or the repo
IW_LLM_MODEL=gemini-2.5-flash scripts/run_llm_labels.sh label   # a wrong model name prints the models your key can use
scripts/run_llm_labels.sh sheet
# fill in runs/phase10_llm/hand_labels.csv (event_type, sentiment, material), then
scripts/run_llm_labels.sh evaluate
```

`.gitignore` skips `*.csv`, `*.parquet` and `*.txt`, so the small result files (`runs/phase10_llm/*`, `jobs/llm/prompt_v1.txt`) are committed with `git add -f`. The downloaded filings and texts stay in `~/iw_llm/`, outside the repo.

Everything after `export` uses only the Python standard library, so it runs with the system `python3` (pyarrow is used for the Parquet copy if it is there). A trial run on the first 5 filings: `scripts/run_llm_labels.sh fetch --limit 5`, then `label --limit 5`.

**Cost and time** (300 filings, about 3,000–3,500 input tokens and 100–150 output tokens each, so about 1M input tokens):
- **Download:** about 900 requests, roughly 3–5 minutes.
- **Labelling:** under about $2 on a paid Flash-class model; free tier if its daily request limit allows 300 calls (otherwise rerun the next day: the script resumes). At the default 10 requests per minute, about 30 minutes.

## Reference-labelling guide

Label from the filing itself, not from the stock move.
- `event_type`: the main event. If there are several, pick the one an investor would care most about.
- `sentiment`: how an investor reading it on the filing day would judge it.
- `material`: would it likely move the stock noticeably?

The same definitions are in `jobs/llm/prompt_v1.txt`. Leave a cell empty if you cannot tell; it is then left out of that field's score.

## Results

### Run notes (Dec 14, 2026)

- **Who did what.** Deeksha built the pipeline and the tests. Rithwik ran it on the cluster (export, sample, fetch, label, sheet, evaluate) and evaluated the results.
- **Reference labels.** The 75 sheet labels were done by Claude Opus 5.5, blind to Gemini's answers. Section 1 is therefore agreement between two models, not accuracy: a mistake both models make still counts as agreement.
- **Model actually used.** The run requested `gemini-2.5-flash`, but the API answered every one of the 300 requests with `gemini-3.5-flash-lite`, as logged in `model_version`. There were no thinking tokens.
- **EDGAR.** All 300 of 300 filings were downloaded, using 800 requests in about 19 minutes at no more than 5 requests a second.
- **Tokens and cost.** The run used 549,868 input and 18,981 output tokens, including the 5-filing trial. The API key was on Google's free tier, so the **actual cost was $0**. At the paid Standard prices for Gemini 3.5 Flash-Lite ($0.30 per 1M input, $2.50 per 1M output) the same run would cost about **$0.21**. Free-tier inputs may be used by Google to improve its products; the inputs here are public SEC filings.

**What the numbers say, honestly**

- **Event type is good.** Against the SEC item codes, which do not depend on either model, Gemini's event type matches **93%** of the 185 filings that have a definite item type: 100% of earnings filings, 97% of exec-change filings and 83% of 1.01 agreements. Most 1.01 "misses" are credit agreements, which the prompt defines as financing. It also agrees with the Claude reference labels on 89% of the 75 (κ 0.87). Nearly all of those disagreements are filings in the catch-all "other" class: investor days, earnings-date notices and rights-plan or charter amendments.
- **Sentiment and materiality are weak.** Agreement is 84% (κ 0.66) for sentiment and 83% (κ 0.62) for materiality. That is only 15 and 9 points above always answering "neutral" and "no".
- **Materiality barely tracks the stock price.** Gemini calls 128 of 300 filings material, but only 29 of the 300 stocks moved materially. 15% of the filings it called material moved, against 6% of those it did not. Its sentiment had the right sign for 10 of 16 material moves (62.5%), too few filings to tell apart from a coin flip.
- **Bottom line.** These labels are good enough to tag what kind of event an 8-K is. They are not good enough to predict whether it will move the stock.

The block below is written by `evaluate.py`.

<!-- RESULTS:START -->
### Coverage

Sampled 8-Ks: **300**. Labelled ok: **300**, no text downloaded: 0, model errors: 0. Model version(s): `gemini-3.5-flash-lite` (300). Prompt: prompt_v1 (83c8e54a71c2). Temperature: 0.0. Mean input: 1,833 tokens.

### 1. Claude reference labels vs LLM

Reference-labelled filings: **75** of 75 on the sheet (75 also have an LLM label).

| Field | n | LLM = reference | Agreement | 95% CI | Cohen's κ | Always-majority baseline |
|---|---:|---:|---:|---:|---:|---:|
| event_type | 75 | 67 | **89.3%** | 80%–94% | 0.87 | 25.3% (exec change) |
| sentiment | 75 | 63 | **84.0%** | 74%–91% | 0.66 | 69.3% (neutral) |
| material | 75 | 62 | **82.7%** | 73%–90% | 0.62 | 73.3% (no) |

**event_type confusion matrix** (rows: reference label, columns: LLM label)

| reference \ LLM | earnings | M&A/agreement | exec change | financing | legal/regulatory | restructuring | other | total |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **earnings** | 14 | · | 1 | · | · | · | · | 15 |
| **M&A/agreement** | · | 13 | · | · | · | · | · | 13 |
| **exec change** | · | · | 19 | · | · | · | · | 19 |
| **financing** | · | · | · | 11 | · | · | · | 11 |
| **legal/regulatory** | · | · | · | · | 1 | · | · | 1 |
| **restructuring** | · | · | · | · | · | 1 | · | 1 |
| **other** | 2 | 2 | · | 1 | 1 | 1 | 8 | 15 |

**event_type disagreements**

- CVS HEALTH Corp (2023-12-05, items 7.01,9.01): reference **other**, LLM **financing**. LLM summary: CVS Health held its 2023 Investor Day, reiterating 2023 guidance, initiating 2024 projections, announcing a 10% dividend increase, and introducing new business models.
- ICF International, Inc. (2020-07-06, items 2.02,9.01): reference **other**, LLM **earnings**. LLM summary: ICF International announced it will release its second quarter 2020 financial results and host a conference call on August 4, 2020.
- Aurora Innovation, Inc. (2025-05-08, items 2.02,5.02,9.01): reference **earnings**, LLM **exec change**. LLM summary: Aurora Innovation announced the departure of its co-founder and Chief Product Officer Sterling Anderson, alongside reporting its first quarter 2025 financial results.
- Aptevo Therapeutics Inc. (2022-11-04, items 1.01,3.03,9.01): reference **other**, LLM **M&A/agreement**. LLM summary: Aptevo Therapeutics entered into Amendment No. 2 to its Rights Agreement, extending the final expiration date to November 4, 2023.
- National Vision Holdings, Inc. (2020-04-07, items 7.01,9.01): reference **other**, LLM **restructuring**. LLM summary: National Vision provided a COVID-19 update announcing temporary store closures, associate furloughs, and expense reduction initiatives.
- JAKKS PACIFIC INC (2019-09-23, items 5.03,9.01): reference **other**, LLM **M&A/agreement**. LLM summary: JAKKS Pacific amended its Certificate of Designations to extend the deadline for entering into a definitive acquisition agreement to October 15, 2019.
- LM FUNDING AMERICA, INC. (2024-09-25, items 2.02,9.01): reference **other**, LLM **earnings**. LLM summary: LM Funding America reported its Bitcoin production and mining operational updates for the month ended August 31, 2024.
- Tarsus Pharmaceuticals, Inc. (2022-05-03, items 8.01): reference **other**, LLM **legal/regulatory**. LLM summary: Tarsus Pharmaceuticals updated the risk factors in its Form 10-K related to clinical drug development and commercialization of its product candidates.

### 2. SEC item codes vs event_type

| Labels | Filings with a definite item type | Label matches an item type | Share |
|---|---:|---:|---:|
| LLM (all labelled) | 185 | 172 | **93.0%** |
| Claude reference (blind sheet) | 50 | 44 | 88.0% |

By sampling bucket (LLM): agreement_1.01 83.3% of 60; earnings_2.02 100.0% of 60; exec_5.02 96.7% of 60; rest 80.0% of 5.

LLM event_type counts: earnings 63, M&A/agreement 44, exec change 64, financing 66, legal/regulatory 14, restructuring 4, other 45.


### 3. Stock reaction vs material and sentiment

| LLM material \ price | material move | no material move |
|---|---:|---:|
| yes | 19 | 109 |
| no | 10 | 162 |

Agreement 60.3% of 300. Of the 29 filings whose stock moved materially, the LLM called 65.5% material. Sentiment had the same sign as the 5-day abnormal return for 10 of 16 material moves with a non-neutral sentiment (62.5%; 50% = coin flip).


<!-- RESULTS:END -->

## Limitations

- **Small sample.** With 75 reference labels, a 95% confidence interval on an agreement rate of about 80% is roughly ±9 points. Per-class numbers for rare types (restructuring, legal/regulatory) rest on a handful of filings.
- **Model reference labels.** The sheet was labelled by Claude Opus 5.5, not people, so two models can share the same mistakes. `sentiment` and `material` are subjective anyway.
- The proposal planned 200 hand labels; we used 75 labels from a second model (Claude Opus) because of time.
- **Item codes are an imperfect check.** One 8-K can carry several items, and 7.01/8.01 can mean anything, so those filings are left out of the item-code check. The reference labels' own agreement with item codes is shown next to the LLM's for scale.
- **Truncated input.** The model sees about 10,000 characters per filing. News buried deep in a long filing can be missed.
- **Stock reaction is not ground truth.** A filing can move the stock for other reasons on the same days, such as market news or other filings. Earnings releases often come with guidance that matters more than the headline.
- **The hosted model can change.** The model version is logged per row, but the same name can point to a newer version later, so a rerun may not match exactly even at temperature 0.
- **Not used in scoring.** These labels are an add-on. They do not change `rule_score`, `ml_score` or any alert.
