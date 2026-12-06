#!/usr/bin/env bash
# Full 2015q1-2025q4 InsiderWatch run on YARN, writing everything under insider/shared/full/
# (IW_RUN=full) so the 2021-2025 outputs in insider/shared/ are untouched.
# Run on the master from ~/insiderwatch, inside tmux or with nohup:
#   scripts/run_full.sh [first_step]      # steps 0-9; resume from a failed step
# Logs: ~/iw_full_logs/<step>.log, timings: ~/iw_full_logs/status
set -uo pipefail
export IW_RUN=full
export PYTHONPATH=~/iw_pylibs   # sklearn/pandas/pyarrow for the driver (alerts)
FIRST=${1:-0}
L=~/iw_full_logs; mkdir -p "$L"
S=/user/va2652_nyu_edu/insider/shared
F=$S/full
Q=$(for y in $(seq 2015 2025); do for q in 1 2 3 4; do printf "%sq%s," "$y" "$q"; done; done); Q=${Q%,}

YARN="spark-submit --master yarn --deploy-mode client --driver-memory 1g --executor-memory 4g \
  --num-executors 4 --executor-cores 2 --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=128"
ML="--archives $HOME/iw_pylibs.zip#pylibs --conf spark.executorEnv.PYTHONPATH=pylibs"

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

copy_inputs() {  # prices and 8-K events cover 2015-2025 already and do not depend on quarters
  hdfs dfs -mkdir -p $F/silver &&
  hdfs dfs -rm -r -f -skipTrash $F/silver/silver_prices $F/silver/silver_events &&
  hdfs dfs -cp $S/silver/silver_prices $S/silver/silver_events $F/silver/ &&
  hdfs dfs -du -s -h $F/silver/*
}

mapreduce() {
  hdfs dfs -rm -r -f -skipTrash $F/routine &&
  (cd jobs/mr && mapred streaming -D mapreduce.job.name=insiderwatch-routine-full -D mapreduce.job.reduces=8 \
    -files mapper.py,reducer.py -cmdenv MIN_YEAR=2015 -input "$F/mr_input/part-*" -output $F/routine \
    -mapper "python3 mapper.py" -reducer "python3 reducer.py")
}

step 0 copy_inputs     copy_inputs
step 1 ingest_trades   $YARN --py-files config.py,jobs/tickers.py jobs/ingest_clean.py --quarters "$Q" --tables trades
step 2 export_mr_input $YARN --py-files config.py jobs/export_mr_input.py --start 2015 --end 2025
step 3 mapreduce       mapreduce
step 4 routine_summary $YARN --py-files config.py jobs/checks/routine_summary.py
step 5 event_returns   $YARN --py-files config.py jobs/returns.py --tables events
step 6 trade_returns   $YARN --py-files config.py jobs/returns.py --tables trades
step 7 alerts          $YARN $ML --py-files config.py,jobs/returns.py jobs/alerts.py
step 8 alerts_summary  $YARN --py-files config.py jobs/checks/alerts_summary.py
step 9 sizes           hdfs dfs -du -h $F $F/silver $F/gold
echo DONE >> "$L/status"
