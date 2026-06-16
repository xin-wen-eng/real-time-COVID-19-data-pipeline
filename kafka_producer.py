"""
COVID-19 Kafka Producer

Reads records line-by-line from a local data file and publishes them
to a Kafka topic with custom partition routing by locationId.

Dependencies:
    pip install kafka-python

Before running:
    1. Kafka is running (e.g. via Docker)
    2. DATA_FILE_PATH points to your local data file
    3. KAFKA_BOOTSTRAP_SERVERS is correct (default: localhost:9092)

Usage:
    python kafka_producer.py
"""

import json
import time
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

# ============================================================
# Config
# ============================================================
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME = "covid19"
TOPIC_PARTITIONS = 3
TOPIC_REPLICATION = 1  # use 1 for local single-node; 2+ for production

# Path to the line-delimited JSON data file
DATA_FILE_PATH = "/path/to/covid19_data.txt"

# Send interval in seconds; 0 = as fast as possible, 0.5 = simulate real-time
SEND_INTERVAL = 0.1
# ============================================================


def create_topic_if_not_exists():
    """Create the Kafka topic if it does not already exist."""
    try:
        admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
        topic = NewTopic(
            name=TOPIC_NAME,
            num_partitions=TOPIC_PARTITIONS,
            replication_factor=TOPIC_REPLICATION,
        )
        admin.create_topics([topic])
        print(f"Topic '{TOPIC_NAME}' created")
        admin.close()
    except TopicAlreadyExistsError:
        print(f"Topic '{TOPIC_NAME}' already exists, skipping creation")
    except Exception as e:
        print(f"Warning: could not create topic: {e}")


def parse_line(line: str):
    """
    Parse one line of data.

    Handles two formats found in the source file:
      1. Standard JSON  (parsed directly)
      2. Escaped JSON   (unescape then parse)
    Returns None if parsing fails.
    """
    line = line.strip()
    if not line:
        return None

    # Attempt direct parse
    try:
        return json.loads(line)
    except json.JSONDecodeError:
        pass

    # Attempt unicode-unescape then parse
    try:
        unescaped = line.encode("utf-8").decode("unicode_escape")
        return json.loads(unescaped)
    except Exception:
        pass

    # Last resort: strip escaped quotes
    try:
        cleaned = line.replace('\\"', '"')
        if cleaned.startswith('"') and cleaned.endswith('"'):
            cleaned = cleaned[1:-1]
        return json.loads(cleaned)
    except Exception:
        return None


def get_partition_key(data: dict):
    """
    Partition strategy: route by locationId to mirror the original
    round-robin behaviour. Falls back to hashing dateId if locationId
    is absent (e.g. time-series records).
    """
    if "locationId" in data and data["locationId"]:
        return data["locationId"] % TOPIC_PARTITIONS
    if "dateId" in data:
        return hash(str(data["dateId"])) % TOPIC_PARTITIONS
    return None


def main():
    print("=" * 50)
    print("COVID-19 Kafka Producer starting")
    print(f"Broker : {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Topic  : {TOPIC_NAME}")
    print(f"File   : {DATA_FILE_PATH}")
    print("=" * 50)

    create_topic_if_not_exists()

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8") if k is not None else None,
        retries=3,
        batch_size=4096,
        linger_ms=100,
    )

    success_count = 0
    skip_count = 0

    try:
        with open(DATA_FILE_PATH, "r", encoding="utf-8") as f:
            lines = f.readlines()

        print(f"Loaded {len(lines)} lines, publishing...\n")

        for i, line in enumerate(lines):
            data = parse_line(line)

            if data is None:
                skip_count += 1
                print(f"[WARN] line {i+1} parse failed, skipping: {line[:50]}...")
                continue

            partition_key = get_partition_key(data)
            future = producer.send(topic=TOPIC_NAME, key=partition_key, value=data)
            success_count += 1

            if success_count % 10 == 0:
                try:
                    metadata = future.get(timeout=5)
                    print(
                        f"sent {success_count} | "
                        f"partition={metadata.partition} | "
                        f"offset={metadata.offset} | "
                        f"id={data.get('dateId', data.get('datetime', 'N/A'))}"
                    )
                except Exception as e:
                    print(f"[ERROR] send failed: {e}")

            time.sleep(SEND_INTERVAL)

        producer.flush()
        print("\n" + "=" * 50)
        print(f"Done. sent={success_count}  skipped={skip_count}")
        print("=" * 50)

    except FileNotFoundError:
        print(f"\n[ERROR] Data file not found: {DATA_FILE_PATH}")
        print("Update DATA_FILE_PATH at the top of the script.")
    except KeyboardInterrupt:
        print(f"\nInterrupted. Sent {success_count} records so far.")
        producer.flush()
    finally:
        producer.close()
        print("Producer closed.")


if __name__ == "__main__":
    main()
