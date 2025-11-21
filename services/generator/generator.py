import os
import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
topic = os.getenv("KAFKA_TOPIC", "ecommerce-events")
mode = os.getenv("MODE", "normal")


def create_producer_with_retry(max_retries: int = 0, delay: float = 3.0) -> KafkaProducer:
    """
    Пытаемся создать KafkaProducer, пока не получится.
    max_retries = 0 → бесконечные попытки.
    """
    attempt = 0
    while True:
        attempt += 1
        try:
            print(f"[generator] trying to connect to Kafka at {bootstrap_servers} (attempt {attempt})...")
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
            print("[generator] connected to Kafka")
            return producer
        except NoBrokersAvailable as e:
            print(f"[generator] Kafka not available yet: {e}")
            if 0 < max_retries < attempt:
                raise
            time.sleep(delay)


producer = create_producer_with_retry()

# --- домен Шмоток (симуляция) ---

MARKETPLACES = [1, 2, 3]
GENDERS = ["female", "male", "unisex"]
MATERIALS = ["cotton", "wool", "leather", "polyester", "denim"]
COLOR_PALETTE = ["black", "white", "red", "blue", "green", "beige", "gray"]
DEVICES = ["mobile", "desktop"]
SOURCES = ["feed", "direct", "search", "recommendation", "instagram_ads"]


def random_colors():
    k = random.randint(1, 3)
    return random.sample(COLOR_PALETTE, k)


def now_ts_str() -> str:
    # Формат, который ClickHouse легко ест как DateTime в JSONEachRow
    return datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")


def make_event_base(event_type: str, user_id: int, session_id: str):
    outfit_id = random.randint(1, 50000)
    marketplace_id = random.choice(MARKETPLACES)
    price = round(random.uniform(500, 20000), 2)
    gender = random.choice(GENDERS)
    material = random.choice(MATERIALS)
    colors = random_colors()
    device = random.choice(DEVICES)
    source = random.choice(SOURCES)

    return {
        "timestamp": now_ts_str(),
        "event_type": event_type,
        "user_id": user_id,
        "session_id": session_id,
        "outfit_id": outfit_id,
        "marketplace_id": marketplace_id,
        "price": price,
        "gender": gender,
        "colors": colors,
        "material": material,
        "device": device,
        "traffic_source": source,
        "feed_id": 0,
        "brand_id": 0,
    }


def session_events():
    user_id = random.randint(1, 100000)
    session_id = f"sess_{random.randint(1, 10_000_000)}"

    n_views = random.randint(1, 7)
    for _ in range(n_views):
        yield make_event_base("outfit_view", user_id, session_id)

        if random.random() < 0.4:
            yield make_event_base("add_to_cart", user_id, session_id)

    if random.random() < 0.5:
        yield make_event_base("checkout_start", user_id, session_id)

        fail_prob = 0.1
        if mode == "payment_issues":
            fail_prob = 0.5
        elif mode == "promo_peak":
            fail_prob = 0.15

        if random.random() < fail_prob:
            yield make_event_base("checkout_failed", user_id, session_id)
        else:
            yield make_event_base("checkout_success", user_id, session_id)


def main():
    print(f"[generator] starting with mode={mode}, topic={topic}, bootstrap_servers={bootstrap_servers}")
    while True:
        for ev in session_events():
            producer.send(topic, ev)
        producer.flush()
        time.sleep(0.2)


if __name__ == "__main__":
    main()
