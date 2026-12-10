# Local testing with a fake data lake

`tests/fake_lake.py` writes a small, random data lake with the same table layouts as `SCHEMA.md`. That's 10 tickers including OTRK with no prices, about 1,500 trades, about 240 8-Ks, routine labels and plan flags. The numbers mean nothing. They exist so the real jobs can run end to end on a laptop, without the cluster.

```bash
pip install pyspark==3.5.3 pandas==2.2.3 pyarrow scikit-learn==1.5.2   # Java 17
python tests/fake_lake.py /tmp/iw_lake
export IW_HDFS_HOME=file:///tmp/iw_lake IW_RUN=full
SS="spark-submit --master local[2] --conf spark.sql.shuffle.partitions=4"

# the existing pipeline, on fake data
$SS --py-files config.py jobs/returns.py --tables events,trades
$SS --py-files config.py,jobs/returns.py jobs/alerts.py
$SS --py-files config.py jobs/alerts_v2.py --young-weight 5

# Task C: dashboard export, then the app
$SS --py-files config.py jobs/export_dashboard.py
IW_DASH_DATA=/tmp/iw_lake/insider/shared/full/export/dashboard dashboard/run.sh

# Task D: Kafka replay with a file stream standing in for Kafka
mkdir -p /tmp/kstream/iw-trades-test /tmp/kstream/iw-events-test
$SS --py-files config.py jobs/stream/consumer.py --netid test --source files:/tmp/kstream --timeout 150 &
sleep 25; $SS --py-files config.py jobs/stream/producer.py --netid test --seconds-per-day 1 --sink files:/tmp/kstream
$SS --py-files config.py jobs/stream/compare_batch.py

# Task H: prices (needs a prices_supplement.csv in /tmp/iw_lake/insider/shared/full/supplement/)
$SS --py-files config.py jobs/analysis/missing_prices.py
$SS --py-files config.py,jobs/returns.py jobs/prices_supplement.py
```

`IW_HDFS_HOME` only changes the base path in `config.py`. On the cluster it is unset, so nothing changes there.

With Java 21, pandas UDFs (`alerts.py`) fail in Spark 3.5 with `DirectByteBuffer ... not available`. Use Java 17, as on the cluster.
