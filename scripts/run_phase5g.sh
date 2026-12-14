#!/usr/bin/env bash
# Phase 5g on the full run (IW_RUN=full), all on YARN. From ~/insiderwatch on the master:
#   scripts/run_phase5g.sh [first_step]       # steps 1-2; logs and timings in ~/iw_5g_logs/
# Reads only existing tables (silver_events, alerts, trade_returns, plan_flags, plan_age, routine_ps,
# event_returns); writes nothing to HDFS. Outputs go to ~/iw_phase5g/{earnings,plan}.
set -uo pipefail
export IW_RUN=full
export PYTHONPATH=~/iw_pylibs:~/iw_plotlibs
FIRST=${1:-1}
L=~/iw_5g_logs; mkdir -p "$L"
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

step 1 earnings $YARN --py-files config.py,jobs/returns.py,jobs/analysis/placebo.py \
                  jobs/analysis/phase5g_earnings.py --out "$HOME/iw_phase5g/earnings"
step 2 plan     $YARN --py-files config.py,jobs/returns.py,jobs/analysis/placebo.py,jobs/analysis/phase5e_plan_age.py \
                  jobs/analysis/phase5g_plan_returns.py --out "$HOME/iw_phase5g/plan"
echo DONE >> "$L/status"
