#!/usr/bin/env bash
# Phase 5b on the full run (IW_RUN=full), all on YARN. From ~/insiderwatch on the master:
#   scripts/run_phase5b.sh [first_step]       # steps 1-5; logs and timings in ~/iw_5b_logs/
set -uo pipefail
export IW_RUN=full
export PYTHONPATH=~/iw_pylibs:~/iw_plotlibs
FIRST=${1:-1}
L=~/iw_5b_logs; mkdir -p "$L"
F=/user/va2652_nyu_edu/insider/shared/full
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

mapreduce_ps() {
  hdfs dfs -rm -r -f -skipTrash $F/routine_ps &&
  (cd jobs/mr && mapred streaming -D mapreduce.job.name=insiderwatch-routine-ps -D mapreduce.job.reduces=8 \
    -files mapper.py,reducer.py -cmdenv MIN_YEAR=2015 -input "$F/mr_input_ps/part-*" -output $F/routine_ps \
    -mapper "python3 mapper.py" -reducer "python3 reducer.py")
}

step 1 trade_returns   $YARN --py-files config.py jobs/returns.py --tables trades
step 2 export_mr_ps    $YARN --py-files config.py jobs/export_mr_input.py --start 2015 --end 2025 --by-code
step 3 mapreduce_ps    mapreduce_ps
step 4 recheck_ps      $YARN --py-files config.py jobs/checks/routine_summary.py _ps
step 5 analysis        $YARN --py-files config.py,jobs/returns.py,jobs/analysis/replication.py \
                         jobs/analysis/replication_5b.py --out "$HOME/iw_phase5b"
echo DONE >> "$L/status"
