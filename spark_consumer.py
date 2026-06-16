"""
COVID-19 PySpark Structured Streaming Consumer

Consumes records from Kafka topic 'covid19', runs four concurrent
Spark SQL aggregations in parallel micro-batches, and persists
results to MySQL via foreachBatch with idempotent REPLACE INTO upserts.

Dependencies:
    pip install pymysql

Run with spark-submit:
    spark-submit \\
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.0 \\
      spark_consumer.py

Or directly (downloads the Kafka connector jar on first run):
    python spark_consumer.py

Note: first run requires internet access to fetch Maven jars.
"""

import pymysql
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType,
)

# ============================================================
# Config
# ============================================================
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "covid19"

MYSQL_HOST = "localhost"
MYSQL_PORT = 3306
MYSQL_USER = "root"
MYSQL_PASSWORD = ""
MYSQL_DB = "bigdata"

CHECKPOINT_BASE = "/tmp/covid19_checkpoint"
# ============================================================


# ============================================================
# MySQL helpers
# ============================================================
def get_mysql_conn():
    return pymysql.connect(
        host=MYSQL_HOST,
        port=MYSQL_PORT,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DB,
        charset="utf8",
    )


def write_to_mysql(df, table, sql, get_values_fn):
    """
    Generic foreachBatch sink: collect the micro-batch and bulk-upsert
    into MySQL using REPLACE INTO for idempotency on restart.
    """
    rows = df.collect()
    if not rows:
        return
    conn = get_mysql_conn()
    try:
        with conn.cursor() as cursor:
            for row in rows:
                cursor.execute(sql, get_values_fn(row))
        conn.commit()
        print(f"  wrote {len(rows)} rows -> {table}")
    except Exception as e:
        print(f"  [ERROR] write to {table} failed: {e}")
        conn.rollback()
    finally:
        conn.close()


# ============================================================
# Schemas
# ============================================================

# Province / city record schema
covid_schema = StructType([
    StructField("provinceName",            StringType()),
    StructField("provinceShortName",       StringType()),
    StructField("cityName",                StringType()),
    StructField("currentConfirmedCount",   IntegerType()),
    StructField("confirmedCount",          IntegerType()),
    StructField("suspectedCount",          IntegerType()),
    StructField("curedCount",              IntegerType()),
    StructField("deadCount",               IntegerType()),
    StructField("locationId",              IntegerType()),
    StructField("pid",                     IntegerType()),
    StructField("cities",                  StringType()),
    StructField("statisticsData",          StringType()),
    StructField("datetime",                StringType()),
])


# ============================================================
# Main
# ============================================================
def main():
    print("=" * 55)
    print("COVID-19 PySpark Structured Streaming Consumer starting")
    print("=" * 55)

    spark = (
        SparkSession.builder
        .appName("Covid19StreamingConsumer")
        .master("local[*]")
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.0")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print("SparkSession ready")

    # Read from Kafka
    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    # Parse JSON value
    parsed_df = (
        raw_df
        .selectExpr("CAST(value AS STRING) as json_str")
        .select(F.from_json("json_str", covid_schema).alias("data"))
        .select("data.*")
    )

    # Split province records (have statisticsData) from city records
    province_df = parsed_df.filter(F.col("statisticsData").isNotNull())
    city_df     = parsed_df.filter(F.col("statisticsData").isNull())

    # ------------------------------------------------------------------
    # Metric 1: national daily summary -> covid19_1
    # ------------------------------------------------------------------
    result1 = province_df.groupBy("datetime").agg(
        F.sum("currentConfirmedCount").alias("currentConfirmedCount"),
        F.sum("confirmedCount").alias("confirmedCount"),
        F.sum("suspectedCount").alias("suspectedCount"),
        F.sum("curedCount").alias("curedCount"),
        F.sum("deadCount").alias("deadCount"),
    )

    def write_result1(df, epoch_id):
        print(f"\n[batch {epoch_id}] covid19_1 (national daily summary)")
        sql = """REPLACE INTO covid19_1
                 (datetime, currentConfirmedCount, confirmedCount,
                  suspectedCount, curedCount, deadCount)
                 VALUES (%s, %s, %s, %s, %s, %s)"""
        write_to_mysql(df, "covid19_1", sql,
                       lambda r: (r.datetime, r.currentConfirmedCount,
                                  r.confirmedCount, r.suspectedCount,
                                  r.curedCount, r.deadCount))

    # ------------------------------------------------------------------
    # Metric 2: per-province daily data -> covid19_2 (map dataset)
    # ------------------------------------------------------------------
    result2 = province_df.select(
        "datetime", "locationId", "provinceShortName",
        "currentConfirmedCount", "confirmedCount",
        "suspectedCount", "curedCount", "deadCount",
    )

    def write_result2(df, epoch_id):
        print(f"\n[batch {epoch_id}] covid19_2 (per-province)")
        sql = """REPLACE INTO covid19_2
                 (datetime, locationId, provinceShortName,
                  currentConfirmedCount, confirmedCount,
                  suspectedCount, curedCount, deadCount)
                 VALUES (%s, %s, %s, %s, %s, %s, %s, %s)"""
        write_to_mysql(df, "covid19_2", sql,
                       lambda r: (r.datetime, r.locationId,
                                  r.provinceShortName,
                                  r.currentConfirmedCount, r.confirmedCount,
                                  r.suspectedCount, r.curedCount, r.deadCount))

    # ------------------------------------------------------------------
    # Metric 3: 116-day national historical trend -> covid19_3
    # statisticsData is a JSON array; explode it per province then
    # re-aggregate to get national totals by dateId.
    # ------------------------------------------------------------------
    stats_df = (
        province_df
        .select(
            "provinceShortName", "locationId",
            F.from_json(
                "statisticsData",
                F.schema_of_json(
                    '[{"dateId":"20200101","confirmedCount":0,'
                    '"currentConfirmedCount":0,"confirmedIncr":0,'
                    '"curedCount":0,"currentConfirmedIncr":0,"curedIncr":0,'
                    '"suspectedCount":0,"suspectedCountIncr":0,'
                    '"deadCount":0,"deadIncr":0}]'
                ),
            ).alias("stats_arr"),
        )
        .select("provinceShortName", "locationId",
                F.explode("stats_arr").alias("s"))
        .select(
            "provinceShortName", "locationId",
            F.col("s.dateId").alias("dateId"),
            F.col("s.confirmedCount").alias("confirmedCount"),
            F.col("s.confirmedIncr").alias("confirmedIncr"),
            F.col("s.curedCount").alias("curedCount"),
            F.col("s.suspectedCount").alias("suspectedCount"),
            F.col("s.deadCount").alias("deadCount"),
        )
    )

    result3 = stats_df.groupBy("dateId").agg(
        F.sum("confirmedIncr").alias("confirmedIncr"),
        F.sum("confirmedCount").alias("confirmedCount"),
        F.sum("suspectedCount").alias("suspectedCount"),
        F.sum("curedCount").alias("curedCount"),
        F.sum("deadCount").alias("deadCount"),
    )

    def write_result3(df, epoch_id):
        print(f"\n[batch {epoch_id}] covid19_3 (historical trend)")
        sql = """REPLACE INTO covid19_3
                 (dateId, confirmedIncr, confirmedCount,
                  suspectedCount, curedCount, deadCount)
                 VALUES (%s, %s, %s, %s, %s, %s)"""
        write_to_mysql(df, "covid19_3", sql,
                       lambda r: (r.dateId, r.confirmedIncr,
                                  r.confirmedCount, r.suspectedCount,
                                  r.curedCount, r.deadCount))

    # ------------------------------------------------------------------
    # Metric 4: imported cases Top-N ranking -> covid19_4
    # City records where cityName == "imported" (境外输入)
    # ------------------------------------------------------------------
    result4 = (
        city_df
        .filter(F.col("cityName") == "imported")
        .groupBy("datetime", "provinceShortName", "pid")
        .agg(F.sum("confirmedCount").alias("confirmedCount"))
        .orderBy(F.col("confirmedCount").desc())
    )

    def write_result4(df, epoch_id):
        print(f"\n[batch {epoch_id}] covid19_4 (imported cases)")
        sql = """REPLACE INTO covid19_4
                 (datetime, provinceShortName, pid, confirmedCount)
                 VALUES (%s, %s, %s, %s)"""
        write_to_mysql(df, "covid19_4", sql,
                       lambda r: (r.datetime, r.provinceShortName,
                                  r.pid, r.confirmedCount))

    # Start all 4 streaming queries
    print("\nStarting streaming queries...")

    q1 = (result1.writeStream
          .foreachBatch(write_result1)
          .outputMode("complete")
          .option("checkpointLocation", f"{CHECKPOINT_BASE}/q1")
          .trigger(processingTime="10 seconds")
          .start())

    q2 = (result2.writeStream
          .foreachBatch(write_result2)
          .outputMode("append")
          .option("checkpointLocation", f"{CHECKPOINT_BASE}/q2")
          .trigger(processingTime="10 seconds")
          .start())

    q3 = (result3.writeStream
          .foreachBatch(write_result3)
          .outputMode("complete")
          .option("checkpointLocation", f"{CHECKPOINT_BASE}/q3")
          .trigger(processingTime="10 seconds")
          .start())

    q4 = (result4.writeStream
          .foreachBatch(write_result4)
          .outputMode("complete")
          .option("checkpointLocation", f"{CHECKPOINT_BASE}/q4")
          .trigger(processingTime="10 seconds")
          .start())

    print("All 4 queries running. Press Ctrl+C to stop.\n")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
