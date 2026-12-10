#!/usr/bin/env bash
# Task D: run the Kafka live replay on the cluster in a tmux window: consumer on top, producer below.
#
#   scripts/run_kafka_demo.sh <netid> [month=2025-03] [seconds_per_day=10]
#   tmux attach -t iw-kafka         # watch it (and screen-record this terminal)
#
# Then, after the producer says "done" and the consumer has printed its last batch (Ctrl-C the consumer):
#   IW_RUN=full spark-submit --master yarn --deploy-mode client --driver-memory 1g --py-files config.py \
#     jobs/stream/compare_batch.py --md runs/phase8_kafka.md
#
# Needs kafka-python-ng in ~/iw_pylibs (installed below if missing). Writes only to Kafka topics
# iw-trades-<netid> / iw-events-<netid> and to shared/full/stream/ (new paths).
set -euo pipefail
NETID=${1:?usage: run_kafka_demo.sh <netid> [month] [seconds_per_day]}
MONTH=${2:-2025-03}
SPD=${3:-10}
cd "$(dirname "$0")/.."
BOOT=$(python3 -c "import config; print(config.KAFKA_BOOTSTRAP)")
PKG=$(python3 -c "import config; print(config.SPARK_KAFKA_PACKAGE)")

if ! PYTHONPATH=~/iw_pylibs python3 -c "import kafka" 2>/dev/null; then
  echo "installing kafka-python-ng into ~/iw_pylibs"
  python3 -m pip install -q --target ~/iw_pylibs kafka-python-ng==2.2.3
fi

TOPICS=$(command -v kafka-topics.sh || ls /usr/lib/kafka/bin/kafka-topics.sh /opt/kafka/bin/kafka-topics.sh 2>/dev/null | head -1 || true)
if [ -n "$TOPICS" ]; then
  for t in "iw-trades-$NETID" "iw-events-$NETID"; do
    # fresh topics so the consumer's "earliest" offset starts at this replay
    "$TOPICS" --bootstrap-server "$BOOT" --delete --topic "$t" 2>/dev/null || true
  done
  sleep 3
  for t in "iw-trades-$NETID" "iw-events-$NETID"; do
    "$TOPICS" --bootstrap-server "$BOOT" --create --if-not-exists --topic "$t" --partitions 2 --replication-factor 1
  done
  "$TOPICS" --bootstrap-server "$BOOT" --list | grep "iw-.*-$NETID" || true
else
  echo "kafka-topics.sh not found; relying on broker auto-create of iw-trades-$NETID / iw-events-$NETID"
fi

# 1. Spark step first, alone (3 GiB per-user cap on the master): dump the month's messages to a file.
DUMP=~/iw_replay_$MONTH.jsonl
IW_RUN=full spark-submit --master yarn --deploy-mode client --driver-memory 1g --py-files config.py \
  jobs/stream/producer.py --netid "$NETID" --month "$MONTH" --dump "$DUMP" 2> ~/iw_kafka_dump.err | tail -1

CONSUMER="IW_RUN=full spark-submit --master yarn --deploy-mode client --driver-memory 1g --executor-memory 2g \
--num-executors 2 --packages $PKG --py-files config.py jobs/stream/consumer.py --netid $NETID --month $MONTH --reset \
2> ~/iw_kafka_consumer.err"
# 2. the producer publishes from that file with plain python3 (no Spark, little memory)
PRODUCER="sleep 75; PYTHONPATH=~/iw_pylibs:. python3 jobs/stream/producer.py --netid $NETID --month $MONTH \
--seconds-per-day $SPD --from-file $DUMP 2> ~/iw_kafka_producer.err"

tmux kill-session -t iw-kafka 2>/dev/null || true
tmux new-session -d -s iw-kafka -x 220 -y 60 "bash -lc '$CONSUMER; exec bash'"
tmux split-window -v -l 12 -t iw-kafka "bash -lc '$PRODUCER; exec bash'"
tmux select-pane -t iw-kafka:0.0
echo "started: tmux attach -t iw-kafka   (consumer top, producer bottom; producer starts after 75 s)"
echo "stderr logs: ~/iw_kafka_consumer.err ~/iw_kafka_producer.err"
