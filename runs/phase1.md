# Phase 1 run: ingest_clean.py

Run on 2026-12-05 on `nyu-dataproc-m` with `--master 'local[4]' --deploy-mode client --driver-memory 1600m`, Spark 3.5.3. Output is under `/user/va2652_nyu_edu/insider/shared/silver/`.

| Table | Args | Rows | Size on HDFS |
|---|---|---|---|
| `silver_trades` | `--quarters 2025q4 --tables trades` | 27,693 | 1.8 MB |
| `silver_prices` | `--tables prices` | 17,296,637 | 260.5 MB |

## silver_trades (2025q4)

### P/S by owner_role

| trans_code | owner_role | count |
|---|---|---:|
| P | 10% owner | 807 |
| P | director | 1,986 |
| P | officer | 2,385 |
| P | other | 159 |
| S | 10% owner | 2,785 |
| S | director | 4,991 |
| S | officer | 14,403 |
| S | other | 177 |

### Data quality

| Check | Rows |
|---|---:|
| null `ticker` | 245 |
| null `trans_date` | 0 |
| `price == 0` | 67 |

### 5 sample rows

```
+--------------------+--------+-----------+----------------+----------+-------------+------------+----------+------------------------------+-------------+------+---------+----------------------+----------------------------+----------+----------+-----------+----------------+--------+------------------+---------------------------+----------+-----------------+-------+------+-----------------+------------------+---------------+----------+-------+
|    accession_number|trans_sk|filing_date|period_of_report|trans_date|document_type|is_amendment|issuer_cik|                   issuer_name|issuer_symbol|ticker|owner_cik|            owner_name|                 owner_title|owner_role|is_officer|is_director|is_ten_pct_owner|is_other|n_reporting_owners|             security_title|trans_code|acquired_disposed| shares| price|            value|shares_owned_after|direct_indirect|aff_10b5_1|quarter|
+--------------------+--------+-----------+----------------+----------+-------------+------------+----------+------------------------------+-------------+------+---------+----------------------+----------------------------+----------+----------+-----------+----------------+--------+------------------+---------------------------+----------+-----------------+-------+------+-----------------+------------------+---------------+----------+-------+
|0001628280-25-044873| 8783217| 2025-10-14|      2025-10-10|2025-10-10|            4|       false|      4904|AMERICAN ELECTRIC POWER CO INC|          AEP|   AEP|  1206908|FOWKE BENJAMIN G S III|                        NULL|  director|     false|       true|           false|   false|                 1|               Common Stock|         S|                D| 5000.0|117.52|         587600.0|           35898.0|              D|      true| 2025q4|
|0001780643-25-000005| 8804395| 2025-11-21|      2025-11-19|2025-11-19|            4|       false|      5513|                    Unum Group|          UNM|   UNM|  1780643|   Zabel Steven Andrew|EVP, Chief Financial Officer|   officer|      true|      false|           false|   false|                 1|               Common Stock|         S|                D| 7500.0| 76.38|         572850.0|          113807.0|              D|     false| 2025q4|
|0001934073-25-000009| 8828725| 2025-12-17|      2025-12-16|2025-12-16|            4|       false|      6201|  American Airlines Group Inc.|          AAL|   AAL|  1934073|         Seymour David| EVP Chief Operating Officer|   officer|      true|      false|           false|   false|                 1|               Common Stock|         S|                D|25595.0| 16.01|        409775.95|          932196.0|              D|     false| 2025q4|
|0001201872-25-000011| 8793229| 2025-11-04|      2025-11-03|2025-11-03|            4|       false|      6281|            ANALOG DEVICES INC|          ADI|   ADI|  1201872|         ROCHE VINCENT|                 Chair & CEO|   officer|      true|       true|           false|   false|                 1|Comm Stock - $.16-2/3 value|         S|                D|10000.0|234.95|        2349500.0|         163640.46|              D|      true| 2025q4|
|0001140361-25-043529| 8811429| 2025-11-26|      2025-11-24|2025-11-24|            4|       false|     10048|       BARNWELL INDUSTRIES INC|          BRN|   BRN|  1612424|       Horowitz Joshua|                        NULL|  director|     false|       true|           false|   false|                 1|               Common Stock|         P|                A|45000.0|   1.1|49500.00000000001|          315276.0|              I|     false| 2025q4|
+--------------------+--------+-----------+----------------+----------+-------------+------------+----------+------------------------------+-------------+------+---------+----------------------+----------------------------+----------+----------+-----------+----------------+--------+------------------+---------------------------+----------+-----------------+-------+------+-----------------+------------------+---------------+----------+-------+
```

## silver_prices (2015–2025)

### 5 sample rows

```
+------+----------+-------+---------------+----+
|ticker|      date|  close|         volume|year|
+------+----------+-------+---------------+----+
|  AADR|2015-01-28|34.5152|1167.7336854905|2015|
|  AADR|2015-07-10|36.0398|212.22201307861|2015|
|  AADR|2015-09-17|33.9993|275.78609429056|2015|
|  AADR|2016-02-05|33.7574|5221.4817034268|2016|
|  AADR|2016-04-28| 36.233|4096.8075568218|2016|
+------+----------+-------+---------------+----+
```
