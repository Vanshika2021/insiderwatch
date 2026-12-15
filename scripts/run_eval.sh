#!/usr/bin/env bash
# Evaluation extras on the full run (IW_RUN=full), all on YARN. From ~/insiderwatch on the master:
#   scripts/run_eval.sh [first_step] [last_step]    # steps 1-3; logs and timings in ~/iw_eval_logs/
#   1 summary_counts -> gold/summary_counts (new path) + ~/iw_eval/summary_counts.csv
#   2 flag_returns   -> ~/iw_eval/flag_returns.json
#   3 iceberg_test   -> gold/iceberg_test (new Iceberg warehouse) + ~/iw_iceberg/results.json
#      (run it when HDFS is otherwise idle: it times reads)
set -uo pipefail
export IW_RUN=full
export PYTHONPATH=~/iw_pylibs:~/iw_plotlibs
FIRST=${1:-1}; LAST=${2:-3}
L=~/iw_eval_logs; mkdir -p "$L"
A=jobs/analysis
YARN="spark-submit --master yarn --deploy-mode client --driver-memory 1g --executor-memory 4g \
  --num-executors 4 --executor-cores 2 --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=128"

step() {  # step <n> <name> <command...>
  local n=$1 name=$2; shift 2
  { [ "$n" -lt "$FIRST" ] || [ "$n" -gt "$LAST" ]; } && return 0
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

step 1 summary_counts $YARN --py-files config.py,jobs/returns.py,$A/placebo.py $A/summary_counts.py --out "$HOME/iw_eval"
step 2 flag_returns   $YARN --py-files config.py,jobs/returns.py,$A/placebo.py,$A/phase5e_plan_age.py,$A/phase5g_plan_returns.py,$A/summary_counts.py \
                        $A/flag_returns.py --out "$HOME/iw_eval"
step 3 iceberg_test   $YARN --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1 --py-files config.py \
                        $A/iceberg_test.py --out "$HOME/iw_iceberg"
echo DONE >> "$L/status"
