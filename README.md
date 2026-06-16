# Real-Time COVID-19 Data Pipeline

A streaming data pipeline that ingests COVID-19 case records into Kafka and processes them with PySpark Structured Streaming, computing four analytical metrics and persisting results to MySQL.

## Stack

- Python + kafka-python
- Apache Kafka (3 partitions, custom routing by locationId)
- PySpark Structured Streaming (Spark 3.2, KRaft-mode Kafka)
- MySQL (REPLACE INTO upserts via foreachBatch)

## Pipeline

```
data file
  -> kafka_producer.py  (parse JSON, route by locationId)
  -> Kafka topic: covid19
  -> spark_consumer.py  (4 parallel Spark SQL aggregations)
  -> MySQL: covid19_1 / covid19_2 / covid19_3 / covid19_4
```

## Metrics

| Table | Description |
|---|---|
| `covid19_1` | National daily summary (confirmed, cured, deaths) |
| `covid19_2` | Per-province daily data for map visualization |
| `covid19_3` | 116-day national historical trend (exploded from nested JSON) |
| `covid19_4` | Imported cases Top-N ranking by province |

## Usage

```bash
# 1. Start Kafka (Docker or local)

# 2. Publish records
python kafka_producer.py

# 3. Start the Spark consumer
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.0 \
  spark_consumer.py
```

Update `DATA_FILE_PATH` in `kafka_producer.py` and MySQL credentials in `spark_consumer.py` before running.
