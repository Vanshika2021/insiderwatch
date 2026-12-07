#!/usr/bin/env bash
# Phase 5e on the full run (IW_RUN=full), all on YARN. From ~/insiderwatch on the master:
#   scripts/run_phase5d.sh [first_step]       # steps 1-4 (args: first last); logs and timings in ~/iw_5e_logs/
set -uo pipefail
export IW_RUN=full
export PYTHONPATH=~/iw_pylibs:~/iw_plotlibs
FIRST=${1:-1}
L=~/iw_5e_logs; mkdir -p "$L"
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

LAST=${2:-9}
step_in() { [ "$1" -gt "$LAST" ] && return 0; step "$@"; }
PA="config.py,jobs/ingest_clean.py,jobs/tickers.py,jobs/analysis/plan_flags.py"
step_in 1 plan_age      $YARN --py-files $PA jobs/analysis/plan_age.py
step_in 2 plan_age_test $YARN --py-files config.py,jobs/returns.py,jobs/analysis/placebo.py \
                          jobs/analysis/phase5e_plan_age.py --out "$HOME/iw_phase5e"
# young-plan weight from the step 2 result (see runs/phase5e.md); override with YOUNG_WEIGHT=...
step_in 3 alerts_v2     $YARN --py-files config.py jobs/alerts_v2.py --young-weight "${YOUNG_WEIGHT:?set YOUNG_WEIGHT}"
step_in 4 v2_check      $YARN --py-files config.py,jobs/returns.py,jobs/analysis/placebo.py \
                          jobs/analysis/phase5e_v2_check.py --out "$HOME/iw_phase5e/v2"
echo DONE >> "$L/status"
