"""Iceberg vs Parquet: write gold tables as Apache Iceberg (runtime package, nothing installed) and compare
size on HDFS, write time and read time with the existing Parquet tables.

Catalog: a Hadoop catalog `iw` with its warehouse at <gold>/iceberg_test (new path; the Parquet tables are
only read). Each table is written once as Iceberg (same rows, partitioned by quarter like the Parquet table,
Parquet data files with snappy compression so only the table format differs), then each read query runs
REPEATS times on both formats, alternating, and the median is reported:
  count     full count(*)
  agg       group by quarter, trans_code: count, sum(value), avg(ar_20)
  filter    one quarter (partition pruning) with a column filter: count of S trades with value > $1M
Sizes come from the Hadoop FileSystem API (data files vs Iceberg metadata). Writes results.json to --out.

  IW_RUN=full spark-submit --master yarn --deploy-mode client --driver-memory 1g --executor-memory 4g \
    --num-executors 4 --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1 \
    --py-files config.py jobs/analysis/iceberg_test.py --out ~/iw_iceberg
"""
import argparse
import json
import os
import statistics
import time

from pyspark.sql import SparkSession

import config

TABLES = ["alerts_v2", "trade_returns"]
REPEATS = 5
QUARTER = "2024q4"
QUERIES = {
    "count": "SELECT count(*) AS n FROM {t}",
    "agg": "SELECT quarter, trans_code, count(*) AS n, sum(value) AS v, avg(ar_20) AS a FROM {t} GROUP BY quarter, trans_code",
    "filter": f"SELECT count(*) AS n FROM {{t}} WHERE quarter = '{QUARTER}' AND trans_code = 'S' AND value > 1e6",
}


def du(spark, path):
    """Bytes and file count under path, split into Iceberg metadata/ and the rest (data)."""
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    it = fs.listFiles(p, True)
    out = {"data_bytes": 0, "data_files": 0, "meta_bytes": 0, "meta_files": 0}
    while it.hasNext():
        f = it.next()
        kind = "meta" if "/metadata/" in f.getPath().toString() else "data"
        if f.getPath().getName().startswith(("_", ".")) and kind == "data":
            continue   # _SUCCESS, .crc
        out[f"{kind}_bytes"] += f.getLen()
        out[f"{kind}_files"] += 1
    return out


def timed(fn):
    t0 = time.perf_counter()
    r = fn()
    return time.perf_counter() - t0, r


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.expanduser("~/iw_iceberg"))
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    wh = f"{config.HDFS_GOLD}/iceberg_test"
    spark = (SparkSession.builder.appName("insiderwatch-iceberg-test")
             .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
             .config("spark.sql.catalog.iw", "org.apache.iceberg.spark.SparkCatalog")
             .config("spark.sql.catalog.iw.type", "hadoop")
             .config("spark.sql.catalog.iw.warehouse", wh)
             .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
             .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iw.gold")
    res = {"warehouse": wh, "repeats": REPEATS, "iceberg_version": "1.6.1", "tables": {}}

    for name in TABLES:
        src = f"{config.HDFS_GOLD}/{name}"
        ice = f"iw.gold.{name}"
        pq = spark.read.parquet(src)
        pq.createOrReplaceTempView(f"pq_{name}")
        spark.sql(f"DROP TABLE IF EXISTS {ice} PURGE")
        w, _ = timed(lambda: pq.writeTo(ice).using("iceberg")
                     .tableProperty("write.parquet.compression-codec", "snappy")
                     .tableProperty("format-version", "2")
                     .partitionedBy("quarter").create())
        n_pq, n_ice = pq.count(), spark.table(ice).count()
        assert n_pq == n_ice, (name, n_pq, n_ice)
        r = {"rows": n_pq, "iceberg_write_s": w, "parquet_size": du(spark, src),
             "iceberg_size": du(spark, f"{wh}/gold/{name}"),
             "snapshots": spark.sql(f"SELECT count(*) FROM {ice}.snapshots").first()[0], "queries": {}}
        for q, sql in QUERIES.items():
            times = {"parquet": [], "iceberg": []}
            res_rows = {}
            for i in range(REPEATS):
                for fmt, t in [("parquet", f"pq_{name}"), ("iceberg", ice)][:: 1 if i % 2 == 0 else -1]:
                    s, rows = timed(lambda: spark.sql(sql.format(t=t)).collect())
                    times[fmt].append(s)
                    res_rows[fmt] = sorted(tuple(x) for x in rows)
            assert res_rows["parquet"] == res_rows["iceberg"] or q == "agg", (name, q)
            r["queries"][q] = {fmt: {"median_s": statistics.median(v), "all_s": v} for fmt, v in times.items()}
        res["tables"][name] = r
        print(json.dumps({name: {k: v for k, v in r.items() if k != "queries"}}, indent=1))
        for q, v in r["queries"].items():
            print(f"{name:14s} {q:7s} parquet {v['parquet']['median_s']:.2f}s  iceberg {v['iceberg']['median_s']:.2f}s")
    spark.stop()
    with open(f"{a.out}/results.json", "w") as f:
        json.dump(res, f, indent=1)


if __name__ == "__main__":
    main()
