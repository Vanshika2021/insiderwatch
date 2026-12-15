#!/usr/bin/env bash
# Phase 10: LLM labels for a sample of 8-Ks. Run from the repo root on the cluster master, one step at a time.
#   export IW_SEC_UA="NYU CS-GY6513 <you>@nyu.edu"      # SEC wants a name + email in the User-Agent
#   scripts/run_llm_labels.sh export      # Spark: 8-K list -> ~/iw_llm/8k_list.csv (new files only)
#   scripts/run_llm_labels.sh sample      # 300 8-Ks, fixed seed -> runs/phase10_llm/sample_8ks.csv
#   scripts/run_llm_labels.sh fetch       # EDGAR download, cached in ~/iw_llm/edgar_cache (~900 requests, ~5 min)
#   read -s GEMINI_API_KEY && export GEMINI_API_KEY
#   scripts/run_llm_labels.sh label       # Gemini (IW_LLM_MODEL, default gemini-2.5-flash), temperature 0
#                                         #   -> runs/phase10_llm/llm_labels.{csv,parquet}
# Extra arguments go to the Python script, e.g. "fetch --limit 5" or "label --limit 5" for a trial run.
#   scripts/run_llm_labels.sh sheet       # blind hand-label sheet -> runs/phase10_llm/hand_labels.csv
#   scripts/run_llm_labels.sh evaluate    # after the sheet is filled in -> results block in runs/phase10_llm.md
set -euo pipefail
cd "$(dirname "$0")/.."
W=~/iw_llm
mkdir -p "$W" runs/phase10_llm

case "${1:-}" in
  export)
    IW_RUN=full spark-submit --master yarn --deploy-mode client --driver-memory 1g --executor-memory 2g \
      --num-executors 2 --py-files config.py jobs/llm/export_8k_list.py --out iw_llm/8k_list
    hdfs dfs -getmerge iw_llm/8k_list "$W/8k_list.csv"
    wc -l "$W/8k_list.csv" ;;
  sample)
    python3 jobs/llm/sample_8ks.py --list "$W/8k_list.csv" --out runs/phase10_llm/sample_8ks.csv ;;
  fetch)
    : "${IW_SEC_UA:?set IW_SEC_UA, e.g. export IW_SEC_UA='NYU CS-GY6513 you@nyu.edu'}"
    python3 jobs/llm/fetch_8k_text.py --sample runs/phase10_llm/sample_8ks.csv --user-agent "$IW_SEC_UA" \
      --cache "$W/edgar_cache" --out "$W/texts.jsonl" "${@:2}" ;;
  label)
    python3 jobs/llm/label_8ks.py --texts "$W/texts.jsonl" --sample runs/phase10_llm/sample_8ks.csv \
      --raw "$W/labels_raw.jsonl" --out-csv runs/phase10_llm/llm_labels.csv --model "${IW_LLM_MODEL:-gemini-2.5-flash}" "${@:2}" ;;
  sheet)
    python3 jobs/llm/make_hand_sheet.py --sample runs/phase10_llm/sample_8ks.csv --texts "$W/texts.jsonl" \
      --out runs/phase10_llm/hand_labels.csv --texts-md "$W/hand_label_texts.md" ;;
  evaluate)
    python3 jobs/llm/evaluate.py --md runs/phase10_llm.md ;;
  *)
    sed -n '2,12p' "$0"; exit 1 ;;
esac
