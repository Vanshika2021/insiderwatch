#!/usr/bin/env bash
# Space test (Prof. Patel): duplicate the source zips on the master, extract them, record disk usage
# (df -h on the local disk, hdfs dfs -du on HDFS) before / at peak / after, then delete every copy.
#   scripts/space_test.sh [log]          # default log: ~/iw_space_test_<date>.txt
# Local copies go to ~/iw_space_test_tmp (deleted at the end), HDFS copies to insider/space_test (deleted).
# The ~1M extracted submissions JSON files stay on local disk only: the HDFS name quota is 300K files.
set -uo pipefail
SRC=~/sec_zips
TMP=~/iw_space_test_tmp
H=/user/va2652_nyu_edu
HT=$H/insider/space_test
LOG=${1:-~/iw_space_test_$(date +%F).txt}

snap() {  # snap <label>
  echo "---- $1 ($(date '+%F %T'))"
  echo "df -h (local home, /tmp):"; df -h ~ /tmp
  echo "du -sh local:"; du -sh "$SRC" "$TMP" 2>/dev/null
  echo "hdfs dfs -count -q -h $H:"; hdfs dfs -count -q -h $H
  echo "hdfs dfs -du -s -h $H/insider/*:"; hdfs dfs -du -s -h "$H/insider/*"
}

{
  echo "==== InsiderWatch space test, host $(hostname), user $USER"
  echo "source: $SRC ($(ls $SRC | wc -l) zip files)"
  snap BEFORE

  t0=$(date +%s)
  mkdir -p $TMP/zips $TMP/extracted
  cp $SRC/*.zip $TMP/zips/
  echo "copied zips: $(du -sh $TMP/zips | cut -f1) in $(( $(date +%s) - t0 ))s"
  t0=$(date +%s)
  for z in $TMP/zips/*.zip; do
    unzip -q -o "$z" -d "$TMP/extracted/$(basename "$z" .zip)"
  done
  echo "extracted: $(du -sh $TMP/extracted | cut -f1), $(find $TMP/extracted -type f | wc -l) files in $(( $(date +%s) - t0 ))s"
  du -sh $TMP/extracted/* | sort -h | tail -5

  t0=$(date +%s)
  hdfs dfs -mkdir -p $HT/zips $HT/extracted
  hdfs dfs -put $TMP/zips/*.zip $HT/zips/
  for d in $TMP/extracted/*form345 $TMP/extracted/d_us_txt; do   # TSVs + Stooq txt; not the 1M submissions JSONs
    hdfs dfs -put "$d" $HT/extracted/
  done
  echo "hdfs put: $(( $(date +%s) - t0 ))s"
  snap PEAK
  echo "hdfs dfs -du -s -h $HT/*:"; hdfs dfs -du -s -h "$HT/*"
  echo "hdfs dfs -count $HT:"; hdfs dfs -count $HT

  hdfs dfs -rm -r -f -skipTrash $HT
  rm -rf $TMP
  snap AFTER
  hdfs dfs -test -e $HT && echo "ERROR: $HT still exists" || echo "$HT deleted"
  [ -e $TMP ] && echo "ERROR: $TMP still exists" || echo "$TMP deleted"
  echo SPACE_TEST_COMPLETE
} > "$LOG" 2>&1
echo "EXIT=$?" >> "$LOG"
