"""Task D, producer: replay one month of Form 4 trades (and the 8-Ks that follow them) into Kafka, sped up.

Reads silver_trades (trades FILED in --month, in filing order) and silver_events + gold/event_returns (8-Ks filed
from the start of --month to --event-days after its end, so 8-Ks that follow late-month trades still arrive).
Everything is collected to the driver (a month is ~10k trades) and published as JSON on a simulated clock:
one simulated day every --seconds-per-day real seconds.

  topic iw-trades-<netid>  key = issuer_cik, value = the trade as it appears on the Form 4 (no scores, no returns)
  topic iw-events-<netid>  key = cik, value = the 8-K plus its 5-day abnormal return and material flag

When does an 8-K arrive? Its items are public on the filing date, but whether it was *material* (|ar_5| >= 16.6%)
is only known after 5 trading days. So each 8-K is published --reaction-lag-days (default 7 calendar days, about
5 trading days) after its filing date, carrying ar_5 and material. The consumer therefore can never use a move
before it could have been observed.

Memory: the master allows 3 GiB per user, and a Spark producer next to the Spark consumer gets killed. So run it in
two steps: --dump <file> (Spark, before the consumer starts) writes the month's messages to a JSON-lines file, then
--from-file <file> publishes them with plain python3 and no Spark (scripts/run_kafka_demo.sh does this).

Sinks: kafka-python (pip install kafka-python-ng into ~/iw_pylibs), else Kafka's kafka-console-producer.sh, or
--sink files:<dir> to write one JSON file per tick for a local test without Kafka.

  PYTHONPATH=~/iw_pylibs IW_RUN=full spark-submit --master yarn --deploy-mode client --driver-memory 1g \
    --py-files config.py jobs/stream/producer.py --netid <netid> --month 2025-03 --seconds-per-day 10
"""
import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import date, datetime, timedelta

import config

TRADE_FIELDS = ["accession_number", "trans_sk", "filing_date", "trans_date", "issuer_cik", "issuer_name", "ticker",
                "owner_cik", "owner_name", "owner_title", "owner_role", "trans_code", "shares", "price", "value",
                "shares_owned_after", "aff_10b5_1", "price_flag"]
EVENT_FIELDS = ["cik", "company", "ticker", "form", "filing_date", "accession_number", "items", "ar_5", "material"]


def jsonable(v):
    if isinstance(v, (date, datetime)):
        return v.isoformat()
    return v


class KafkaPySink:
    def __init__(self, bootstrap):
        from kafka import KafkaProducer
        self.p = KafkaProducer(bootstrap_servers=bootstrap.split(","), linger_ms=20,
                               key_serializer=lambda k: str(k).encode(), value_serializer=lambda v: json.dumps(v).encode())

    def send(self, topic, key, value):
        self.p.send(topic, key=key, value=value)

    def flush(self):
        self.p.flush()

    def close(self):
        self.p.flush()
        self.p.close()


class ConsoleProducerSink:
    """Pipes key|json lines into one kafka-console-producer.sh process per topic."""

    def __init__(self, bootstrap, script):
        self.bootstrap, self.script, self.procs = bootstrap, script, {}

    def _proc(self, topic):
        if topic not in self.procs:
            self.procs[topic] = subprocess.Popen(
                [self.script, "--bootstrap-server", self.bootstrap, "--topic", topic, "--property", "parse.key=true",
                 "--property", "key.separator=|"], stdin=subprocess.PIPE, text=True)
        return self.procs[topic]

    def send(self, topic, key, value):
        p = self._proc(topic)
        p.stdin.write(f"{key}|{json.dumps(value)}\n")

    def flush(self):
        for p in self.procs.values():
            p.stdin.flush()

    def close(self):
        for p in self.procs.values():
            p.stdin.close()
            p.wait(timeout=60)


class FileSink:
    """Local test without Kafka: <dir>/<topic>/tick-<n>.json (one JSON object per line), written atomically so a
    Spark file stream sees each tick once."""

    def __init__(self, path):
        self.path, self.buf, self.n = path, {}, 0

    def send(self, topic, key, value):
        self.buf.setdefault(topic, []).append(value)

    def flush(self):
        for topic, rows in self.buf.items():
            d = os.path.join(self.path, topic)
            os.makedirs(d, exist_ok=True)
            tmp = os.path.join(self.path, f".tmp-{topic}-{self.n}")
            with open(tmp, "w") as f:
                f.write("\n".join(json.dumps(r) for r in rows) + "\n")
            os.replace(tmp, os.path.join(d, f"tick-{self.n:06d}.json"))
        self.buf, self.n = {}, self.n + 1

    def close(self):
        self.flush()


def find_console_producer():
    for p in [shutil.which("kafka-console-producer.sh"), "/usr/lib/kafka/bin/kafka-console-producer.sh",
              "/opt/kafka/bin/kafka-console-producer.sh"]:
        if p and os.path.exists(p):
            return p
    return None


def make_sink(spec, bootstrap):
    if spec.startswith("files:"):
        return FileSink(spec.split(":", 1)[1])
    if spec in ("auto", "kafka-python"):
        try:
            return KafkaPySink(bootstrap)
        except ImportError:
            if spec == "kafka-python":
                raise
    script = find_console_producer()
    if not script:
        sys.exit("no Kafka client: pip install --target ~/iw_pylibs kafka-python-ng (and set PYTHONPATH=~/iw_pylibs), "
                 "or put kafka-console-producer.sh on PATH")
    print(f"using {script}")
    return ConsoleProducerSink(bootstrap, script)


def load(spark, month, event_days, lag_days):
    from pyspark.sql import functions as F
    m0 = datetime.strptime(month, "%Y-%m").date()
    m1 = (m0.replace(day=28) + timedelta(days=4)).replace(day=1)          # first day of next month
    tr = (spark.read.parquet(f"{config.HDFS_SILVER}/silver_trades")
          .where((F.col("filing_date") >= F.lit(m0)) & (F.col("filing_date") < F.lit(m1)))
          .select(*TRADE_FIELDS).orderBy("filing_date", "accession_number", "trans_sk"))
    ev = (spark.read.parquet(f"{config.HDFS_SILVER}/silver_events")
          .where((F.col("filing_date") >= F.lit(m0)) & (F.col("filing_date") < F.lit(m1 + timedelta(days=event_days))))
          .select("cik", "company", "ticker", "form", "filing_date", "accession_number", "items")
          .join(spark.read.parquet(f"{config.HDFS_GOLD}/event_returns").select("cik", "accession_number", "ar_5", "material"),
                ["cik", "accession_number"], "left")
          .select(*EVENT_FIELDS))
    trades = [{k: jsonable(v) for k, v in r.asDict().items()} for r in tr.collect()]
    events = [{k: jsonable(v) for k, v in r.asDict().items()} for r in ev.collect()]
    for e in events:
        e["known_date"] = (date.fromisoformat(e["filing_date"]) + timedelta(days=lag_days)).isoformat()
    return m0, trades, events


def schedule(m0, trades, events):
    """(sim_day_offset, fraction_of_day, topic_kind, msg) in publication order. Trades of one filing day are spread
    over that simulated day; 8-Ks come at the start of their known_date."""
    out = []
    by_day = {}
    for t in trades:
        by_day.setdefault(t["filing_date"], []).append(t)
    for d, ts in by_day.items():
        off = (date.fromisoformat(d) - m0).days
        for i, t in enumerate(ts):
            out.append((off, (i + 1) / (len(ts) + 1), "trades", t))
    for e in events:
        out.append(((date.fromisoformat(e["known_date"]) - m0).days, 0.0, "events", e))
    out.sort(key=lambda x: (x[0], x[1], x[2] != "events"))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--netid", required=True, help="topics are iw-trades-<netid> and iw-events-<netid>")
    ap.add_argument("--month", default="2025-03", help="replay trades filed in this month (YYYY-MM)")
    ap.add_argument("--seconds-per-day", type=float, default=10.0, help="real seconds per simulated day")
    ap.add_argument("--event-days", type=int, default=45, help="also replay 8-Ks filed this many days after the month")
    ap.add_argument("--reaction-lag-days", type=int, default=7, help="8-K published this long after filing (ar_5 known)")
    ap.add_argument("--start-day", type=int, default=0, help="skip the first N simulated days")
    ap.add_argument("--max-days", type=int, default=0, help="stop after N simulated days (0 = all)")
    ap.add_argument("--sink", default="auto", help="auto | kafka-python | console | files:<dir>")
    ap.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP)
    ap.add_argument("--dump", default="", help="write the month's messages to this JSON-lines file and exit (Spark)")
    ap.add_argument("--from-file", default="", help="publish from a --dump file, without Spark")
    a = ap.parse_args()

    if a.from_file:
        with open(a.from_file) as f:
            rows = [json.loads(line) for line in f]
        head = rows[0]
        m0 = date.fromisoformat(head["month_start"])
        trades = [r["msg"] for r in rows[1:] if r["kind"] == "trades"]
        events = [r["msg"] for r in rows[1:] if r["kind"] == "events"]
    else:
        from pyspark.sql import SparkSession
        spark = (SparkSession.builder.appName("insiderwatch-kafka-producer")
                 .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED").getOrCreate())
        spark.sparkContext.setLogLevel("WARN")
        m0, trades, events = load(spark, a.month, a.event_days, a.reaction_lag_days)
        spark.stop()
        if a.dump:
            with open(a.dump, "w") as f:
                f.write(json.dumps({"month_start": m0.isoformat(), "month": a.month}) + "\n")
                for kind, rows in (("trades", trades), ("events", events)):
                    for m in rows:
                        f.write(json.dumps({"kind": kind, "msg": m}) + "\n")
            print(f"wrote {len(trades):,} trades and {len(events):,} 8-Ks to {a.dump}")
            return
    plan = schedule(m0, trades, events)
    topics = {"trades": f"iw-trades-{a.netid}", "events": f"iw-events-{a.netid}"}
    last_day = max(p[0] for p in plan) if plan else 0
    print(f"month {a.month}: {len(trades):,} trades, {len(events):,} 8-Ks; {last_day + 1} simulated days at "
          f"{a.seconds_per_day}s/day = {(last_day + 1) * a.seconds_per_day / 60:.1f} min -> {topics['trades']}, {topics['events']}")

    sink = make_sink(a.sink, a.bootstrap)
    t0 = time.time()
    sent = {"trades": 0, "events": 0}
    day = None
    for off, frac, kind, msg in plan:
        if off < a.start_day:
            continue
        if a.max_days and off >= a.start_day + a.max_days:
            break
        due = t0 + (off - a.start_day + frac) * a.seconds_per_day
        if day is not None and off != day:
            sink.flush()
            print(f"  sim {m0 + timedelta(days=day)}: sent {sent['trades']:,} trades, {sent['events']:,} 8-Ks so far", flush=True)
        day = off
        wait = due - time.time()
        if wait > 0:
            if isinstance(sink, FileSink):
                sink.flush()
            time.sleep(wait)
        msg = dict(msg, sim_ts=datetime.now().isoformat(timespec="milliseconds"))
        sink.send(topics[kind], msg["issuer_cik"] if kind == "trades" else msg["cik"], msg)
        sent[kind] += 1
    sink.close()
    print(f"done: {sent['trades']:,} trades and {sent['events']:,} 8-Ks in {time.time() - t0:.0f}s")


if __name__ == "__main__":
    main()
