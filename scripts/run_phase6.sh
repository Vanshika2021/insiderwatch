#!/usr/bin/env bash
# Phase 6 (trade-time ML model) on the full run (IW_RUN=full), on YARN. From ~/insiderwatch on the master:
#   nohup scripts/run_phase6.sh > /dev/null 2>&1 &      # status and log in ~/iw_phase6/
# Writes only new paths: shared/full/gold/phase6/{features,predictions,models/lr,models/gbt}.
set -uo pipefail
export IW_RUN=full
export PYTHONPATH=~/iw_pylibs
OUT=~/iw_phase6; mkdir -p "$OUT"
t0=$(date +%s)
echo "$(date '+%F %T') start phase6" > "$OUT/status"
spark-submit --master yarn --deploy-mode client --driver-memory 1g --executor-memory 4g \
  --num-executors 4 --executor-cores 2 --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=128 \
  --archives ~/iw_pylibs.zip#pylibs --conf spark.executorEnv.PYTHONPATH=pylibs \
  --py-files config.py,jobs/returns.py jobs/analysis/phase6_model.py --out "$OUT" > "$OUT/phase6.log" 2>&1
rc=$?
echo "$(date '+%F %T') $([ $rc -eq 0 ] && echo ok || echo "FAIL (exit $rc)") $(( $(date +%s) - t0 ))s" >> "$OUT/status"
echo DONE >> "$OUT/status"
