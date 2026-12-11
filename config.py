"""InsiderWatch shared settings."""
import os

START_YEAR = 2015
END_YEAR = 2025

# IW_HDFS_HOME lets tests point every path at a local folder (e.g. file:///tmp/iw_lake); unset on the cluster.
HDFS_HOME = os.environ.get("IW_HDFS_HOME", "/user/va2652_nyu_edu")
HDFS_RAW = f"{HDFS_HOME}/insider/raw"
# Teammates have rwx here (HDFS ACLs); raw/ is read-only for them.
HDFS_SHARED = f"{HDFS_HOME}/insider/shared"
# IW_RUN=full puts every silver/gold/MR path under shared/full/ (the 2015-2025 run), leaving the
# 2021-2025 test outputs in shared/ untouched. Only the driver reads this.
RUN = os.environ.get("IW_RUN", "")
HDFS_RUN = f"{HDFS_SHARED}/{RUN}" if RUN else HDFS_SHARED
# First year of Form 345 data in this run (routine labels need 3 prior years).
MIN_YEAR = int(os.environ.get("IW_MIN_YEAR", "2015" if RUN == "full" else "2021"))
HDFS_SILVER = f"{HDFS_RUN}/silver"
HDFS_GOLD = f"{HDFS_RUN}/gold"
HDFS_MR_INPUT = f"{HDFS_RUN}/mr_input"
HDFS_ROUTINE = f"{HDFS_RUN}/routine"

# Cluster: Spark 3.5.3 / Scala 2.12
SPARK_VERSION = "3.5.3"
SCALA_VERSION = "2.12"
SPARK_KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_{SCALA_VERSION}:{SPARK_VERSION}"
# Not installed on the cluster; version chosen for Spark 3.5, not yet tested there.
ICEBERG_PACKAGE = f"org.apache.iceberg:iceberg-spark-runtime-3.5_{SCALA_VERSION}:1.6.1"

# Kafka 3.1.0 brokers run on the workers (ZooKeeper on the master at localhost:2181).
KAFKA_BROKERS = [
    "nyu-dataproc-w-0.c.hpc-dataproc-19b8.internal:9092",
    "nyu-dataproc-w-1.c.hpc-dataproc-19b8.internal:9092",
]
KAFKA_BOOTSTRAP = ",".join(KAFKA_BROKERS)
