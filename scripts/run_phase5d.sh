#!/usr/bin/env bash
# Phase 5d on the full run (IW_RUN=full), all on YARN. From ~/insiderwatch on the master:
#   scripts/run_phase5d.sh [first_step]       # steps 1-3; logs and timings in ~/iw_5d_logs/
set -uo pipefail
export IW_RUN=full
export PYTHONPATH=~/iw_pylibs:~/iw_plotlibs
FIRST=${1:-1}
L=~/iw_5d_logs; mkdir -p "$L"
YARN="spark-submit --master yarn --deploy-mode client --driver-memory 1g --executor-memory 4g \
  --num-executors 4 --executor-cores 2 --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=128"

step() {  # step <n> <name> <command...>
  local n=$1 name=$2; shift 2
  [ "$n" -lt "$FIRST" ] && return 0
  local t0=$(date +%s)
  echo "$(date '+%F %T') start $n $name" >> "$L/status"
  "$@" > "$L/$n-$name.log" 2>&1
  local rc=$?
  if [ $rc -eq 0 ]; then
    echo "$(date '+%F %T') ok    $n $name $(( $(date +%s) - t0 ))s" >> "$L/status"
  else
    echo "$(date '+%F %T') FAIL  $n $name $(( $(date +%s) - t0 ))s (exit $rc)" >> "$L/status"
    echo DONE >> "$L/status"; exit 1
  fi
}

step 1 plan_flags  $YARN --py-files config.py,jobs/ingest_clean.py,jobs/tickers.py jobs/analysis/plan_flags.py
step 2 placebo_10b51 $YARN --py-files config.py,jobs/returns.py,jobs/analysis/placebo.py \
                       jobs/analysis/phase5d_10b51.py --out "$HOME/iw_phase5d"
step 3 cases       $YARN --py-files config.py,jobs/ingest_clean.py,jobs/tickers.py \
                       jobs/analysis/cases.py --out "$HOME/iw_phase5d/cases"
echo DONE >> "$L/status"
