# Phase 9: LLM labels for 8-K filings (small scale)

## Summary in plain English

- **What it does.** A hosted LLM (Google Gemini, through its API) reads a stratified random sample of 300 8-K filings and labels each one:
  - `event_type`: earnings, M&A/agreement, exec change, financing, legal/regulatory, restructuring or other.
  - `sentiment`: likely effect on the stock (positive, negative or neutral).
  - `material`: yes or no.
  - A one-line `summary`.
- **How the labels are checked.**
  - **Blind hand labels.** A random 75 of the 300 are labelled by hand on a sheet that shows no LLM answers, item codes or returns.
  - **SEC item codes.** For example, item 2.02 should come out as earnings.
  - **Our own stock-reaction data.** The price-based `material` flag and the sign of the 5-day abnormal return, from `gold/event_returns`.
- **Why it is small.** The proposal planned to label all 800k 8-Ks with an open model on Ray/vLLM. The NYU Dataproc cluster has no GPU, so that is out:
  - A small CPU model would take about a minute per filing on the master, within the 3 GiB per-user cap.
  - Labelling every filing through an API would cost real money and take days under free-tier rate limits.
  - 300 filings is enough to measure how accurate the labels are. That is the question the proposal's accuracy check asked.
- **What it is not.** The labels are not joined into the alert score. They are keyed by `accession_number`, so they can be joined to `silver_events` and the trades later.

## Pipeline

```
silver_events + gold/event_returns ──► export_8k_list.py (Spark) ──► ~/iw_llm/8k_list.csv
     ──► sample_8ks.py (seed 6513) ──► runs/phase9_llm/sample_8ks.csv (300 rows)
     ──► fetch_8k_text.py (EDGAR, cached) ──► ~/iw_llm/texts.jsonl
     ──► label_8ks.py (Gemini, temperature 0, prompt_v1.txt) ──► runs/phase9_llm/llm_labels.{csv,parquet}
     ──► make_hand_sheet.py ──► runs/phase9_llm/hand_labels.csv (filled in by hand)
     ──► evaluate.py ──► results block below
```

| Piece | File | Notes |
|---|---|---|
| Export | `jobs/llm/export_8k_list.py` | Reads `silver_events` and `gold/event_returns`. Writes a CSV to `iw_llm/8k_list` in your own HDFS home. No shared table is touched |
| Sample | `jobs/llm/sample_8ks.py` | 60 per bucket: `earnings_2.02`, `agreement_1.01`, `exec_5.02`, `other_8.01` (8.01 with only 7.01/9.01) and `rest` (every other item mix). Each bucket is spread evenly over 2015–2025. Eligible filings: original 8-Ks (not 8-K/A) with item codes and a 5-day return |
| Download | `jobs/llm/fetch_8k_text.py` | Fetches the `-index.htm` page, the main 8-K document and EX-99.1 (else the first EX-99.x). Sends a User-Agent with a name and email, makes at most 5 requests a second (SEC allows 10), and backs off on 429/5xx. Every file is cached per accession |
| Text | `jobs/llm/llm_lib.py` | Strips HTML and drops the hidden inline-XBRL header. Removes the cover page (everything before the first `Item x.xx`) and the signature block. Keeps the first 4,000 characters of the 8-K and the first 6,000 of the press release, or 10,000 of the 8-K when there is no exhibit |
| Label | `jobs/llm/label_8ks.py` + `jobs/llm/prompt_v1.txt` | Gemini `generateContent` at temperature 0, with a JSON response schema whose enums are the allowed values. Every answer is validated again and bad answers are retried. Logs the requested model, the model version the API reports, the prompt hash and token counts. Resumable |
| Hand sheet | `jobs/llm/make_hand_sheet.py` | 75 random filings (seed 6514), shuffled. Shows the EDGAR link and, in a separate file, the exact text the model read |
| Check | `jobs/llm/evaluate.py` | Accuracy per field (95% Wilson interval), Cohen's κ, an always-majority baseline, the event_type confusion matrix, agreement with item codes, and a comparison with the stock reaction |
| Runner | `scripts/run_llm_labels.sh` | One step per call: `export`, `sample`, `fetch`, `label`, `sheet`, `evaluate` |
| Tests | `tests/test_llm_labels.py` | Index parsing, HTML to text, truncation, sampling, label validation, hand-label reader, cache and User-Agent. No network |

## How to run (cluster master)

```bash
export IW_SEC_UA="NYU CS-GY6513 <netid>@nyu.edu"
scripts/run_llm_labels.sh export
scripts/run_llm_labels.sh sample
scripts/run_llm_labels.sh fetch
read -s GEMINI_API_KEY && export GEMINI_API_KEY     # the key is never written to a file or the repo
IW_LLM_MODEL=gemini-2.5-flash scripts/run_llm_labels.sh label   # a wrong model name prints the models your key can use
scripts/run_llm_labels.sh sheet
# fill in runs/phase9_llm/hand_labels.csv (event_type, sentiment, material), then
scripts/run_llm_labels.sh evaluate
```

`.gitignore` skips `*.csv`, `*.parquet` and `*.txt`, so the small result files (`runs/phase9_llm/*`, `jobs/llm/prompt_v1.txt`) are committed with `git add -f`. The downloaded filings and texts stay in `~/iw_llm/`, outside the repo.

Everything after `export` uses only the Python standard library, so it runs with the system `python3` (pyarrow is used for the Parquet copy if it is there). A trial run on the first 5 filings: `scripts/run_llm_labels.sh fetch --limit 5`, then `label --limit 5`.

**Cost and time** (300 filings, about 3,000–3,500 input tokens and 100–150 output tokens each, so about 1M input tokens):
- **Download:** about 900 requests, roughly 3–5 minutes.
- **Labelling:** under about $2 on a paid Flash-class model; free tier if its daily request limit allows 300 calls (otherwise rerun the next day: the script resumes). At the default 10 requests per minute, about 30 minutes.

## Hand-labelling guide

Label from the filing itself, not from the stock move.
- `event_type`: the main event. If there are several, pick the one an investor would care most about.
- `sentiment`: how an investor reading it on the filing day would judge it.
- `material`: would it likely move the stock noticeably?

The same definitions are in `jobs/llm/prompt_v1.txt`. Leave a cell empty if you cannot tell; it is then left out of that field's score.

## Results

The block below is written by `evaluate.py`.

<!-- RESULTS:START -->
Not run yet. The pipeline has been tested end to end on fake data with the keyword-based `--backend mock`. It has not yet been run on real filings.
<!-- RESULTS:END -->

## Limitations

- **Small sample.** With 75 hand labels, a 95% confidence interval on an accuracy of about 80% is roughly ±9 points. Per-class numbers for rare types (restructuring, legal/regulatory) rest on a handful of filings.
- **One labeller.** The hand labels are one person's judgment. `sentiment` and `material` are subjective, so some disagreement is expected even between two people.
- **Item codes are an imperfect check.** One 8-K can carry several items, and 7.01/8.01 can mean anything, so those filings are left out of the item-code check. The hand labels' own agreement with item codes is shown next to the LLM's for scale.
- **Truncated input.** The model sees about 10,000 characters per filing. News buried deep in a long filing can be missed.
- **Stock reaction is not ground truth.** A filing can move the stock for other reasons on the same days, such as market news or other filings. Earnings releases often come with guidance that matters more than the headline.
- **The hosted model can change.** The model version is logged per row, but the same name can point to a newer version later, so a rerun may not match exactly even at temperature 0.
- **Not used in scoring.** These labels are an add-on. They do not change `rule_score`, `ml_score` or any alert.
