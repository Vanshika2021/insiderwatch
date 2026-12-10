#!/usr/bin/env bash
# Phase 5f on the full run (IW_RUN=full), all on YARN. From ~/insiderwatch on the master:
#   nohup scripts/run_phase5f.sh [first_step] > /dev/null 2>&1 &     # status and logs in ~/iw_phase5f/
# Needs the supplement CSV on HDFS (scripts/fetch_supplement_prices.py, run on a laptop).
set -uo pipefail
export IW_RUN=full
export PYTHONPATH=~/iw_pylibs
FIRST=${1:-1}
L=~/iw_phase5f; mkdir -p "$L"
RAW=${RAW:-/user/sa9880_nyu_edu/iw_phase5f/supplement_raw.csv}
YARN="spark-submit --master yarn --deploy-mode client --driver-memory 1g --executor-memory 4g \
  --num-executors 4 --executor-cores 2 --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=128 \
  --archives $HOME/iw_pylibs.zip#pylibs --conf spark.executorEnv.PYTHONPATH=pylibs"
step() {
  local n=$1 name=$2; shift 2
  [ "$n" -lt "$FIRST" ] && return 0
  local t0=$(date +%s)
  echo "$(date '+%F %T') start $n $name" >> "$L/status"
  "$@" > "$L/$n-$name.log" 2>&1
  local rc=$?
  if [ $rc -eq 0 ]; then echo "$(date '+%F %T') ok    $n $name $(( $(date +%s) - t0 ))s" >> "$L/status"
  else echo "$(date '+%F %T') FAIL  $n $name $(( $(date +%s) - t0 ))s (exit $rc)" >> "$L/status"; echo DONE >> "$L/status"; exit 1; fi
}
step 1 prices    $YARN --py-files config.py,jobs/returns.py,jobs/alerts_v2.py jobs/analysis/phase5f_prices.py --raw "$RAW" --out "$L"
step 2 campaigns $YARN --py-files config.py jobs/analysis/phase5f_campaigns.py --out "$L"
step 3 check     $YARN --py-files config.py,jobs/returns.py,jobs/analysis/placebo.py,jobs/ingest_clean.py,jobs/tickers.py,jobs/analysis/cases.py \
                 jobs/analysis/phase5f_check.py --out "$L"
echo DONE >> "$L/status"
