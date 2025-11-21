import os
import json
import time
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
import requests

bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
topic = os.getenv("KAFKA_TOPIC", "ecommerce-events")
group_id = os.getenv("KAFKA_GROUP_ID", "ecom-consumer")

ch_url = os.getenv("CLICKHOUSE_URL", "http://clickhouse:8123")
ch_user = os.getenv("CLICKHOUSE_USER", "default")
ch_password = os.getenv("CLICKHOUSE_PASSWORD", "")
ch_db = os.getenv("CLICKHOUSE_DB", "default")
ch_table = os.getenv("CLICKHOUSE_TABLE", "events")


def create_consumer_with_retry(max_retries: int = 0, delay: float = 3.0) -> KafkaConsumer:
    attempt = 0
    while True:
        attempt += 1
        try:
            print(f"[consumer] trying to connect to Kafka at {bootstrap_servers} (attempt {attempt})...")
            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=bootstrap_servers,
                group_id=group_id,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                enable_auto_commit=False,
                auto_offset_reset="earliest",
            )
            print("[consumer] connected to Kafka")
            return consumer
        except NoBrokersAvailable as e:
            print(f"[consumer] Kafka not available yet: {e}")
            if 0 < max_retries < attempt:
                raise
            time.sleep(delay)


consumer = create_consumer_with_retry()


def make_insert_query():
    # Явно укажем database в URL, а здесь используем только table
    return f"INSERT INTO {ch_table} FORMAT JSONEachRow\n"


def convert_event(ev: dict):
    return {
        "ts": ev.get("timestamp"),
        "event_type": ev.get("event_type", ""),

        "user_id": int(ev.get("user_id", 0)),
        "session_id": ev.get("session_id", ""),

        "outfit_id": int(ev.get("outfit_id", 0)),
        "marketplace_id": int(ev.get("marketplace_id", 0)),
        "price": float(ev.get("price", 0.0)),
        "gender": ev.get("gender", ""),
        "colors": ev.get("colors", []),
        "material": ev.get("material", ""),

        "traffic_source": ev.get("traffic_source", ""),
        "device": ev.get("device", ""),

        "feed_id": int(ev.get("feed_id", 0)),
        "brand_id": int(ev.get("brand_id", 0)),
    }


def send_batch(batch):
    if not batch:
        return

    payload_lines = [json.dumps(convert_event(e)) for e in batch]
    data = make_insert_query() + "\n".join(payload_lines)

    params = {
        "user": ch_user,
        "password": ch_password,
        "database": ch_db,
    }

    for attempt in range(3):
        try:
            resp = requests.post(
                ch_url,
                params=params,
                data=data.encode("utf-8"),
                timeout=5,
            )
            if resp.status_code != 200:
                print(f"[consumer] ClickHouse response status={resp.status_code}, body={resp.text}")
                resp.raise_for_status()
            return
        except Exception as e:
            print(f"[consumer] ClickHouse insert failed (attempt {attempt+1}): {e}")
            time.sleep(1)

    raise RuntimeError("Failed to insert batch into ClickHouse")


def main():
    batch = []
    BATCH_SIZE = 200
    BATCH_TIMEOUT = 2
    last_flush = time.time()

    print(f"[consumer] starting, topic={topic}, group_id={group_id}, bootstrap_servers={bootstrap_servers}")

    for msg in consumer:
        batch.append(msg.value)

        if len(batch) >= BATCH_SIZE or (time.time() - last_flush) >= BATCH_TIMEOUT:
            try:
                send_batch(batch)
                consumer.commit()
                batch.clear()
                last_flush = time.time()
            except Exception as e:
                print("[consumer] error on batch:", e)
                time.sleep(2)


if __name__ == "__main__":
    main()
