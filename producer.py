"""
producer.py — Kafka producer that streams raw text for sentiment analysis.

Usage
-----
    python producer.py

Sends a message with a randomised tweet‑like sentence every 2 seconds to the
``raw-text`` Kafka topic.
"""

import json
import logging
import os
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC_OUT", "raw-text")

# ── Sample sentence templates ──────────────────────────────────────────────
SAMPLES = [
    "This product is absolutely amazing, I love it!",
    "Terrible experience, worst purchase ever.",
    "It's okay, nothing special but gets the job done.",
    "Absolutely fantastic service, highly recommend!",
    "I'm so disappointed, this is a scam.",
    "Pretty good quality for the price.",
    "Worst customer support I've ever dealt with.",
    "Great value and fast shipping!",
    "Not bad, but could be way better.",
    "I hate how complicated this is to set up.",
    "Incredible! Exceeded all my expectations.",
    "Meh, it's fine I guess.",
    "Why does this keep breaking? So frustrating!",
    "Perfect, just what I needed!",
    "Don't waste your money on this garbage.",
    "Really useful and well designed.",
    "Horrible, broken on arrival.",
    "Decent product, average quality.",
    "I'm thrilled with my purchase, thank you!",
    "Awful customer service, very rude staff.",
]


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=[KAFKA_BOOTSTRAP],
        value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8"),
        acks="all",
        retries=3,
    )


def produce_loop() -> None:
    producer = create_producer()
    logger.info("Producer started → topic '%s'", TOPIC)

    idx = 0
    try:
        while True:
            msg_id = str(uuid.uuid4())
            # Rotate through samples
            text = SAMPLES[idx % len(SAMPLES)]
            idx += 1

            record = {
                "id": msg_id,
                "text": text,
                "created_at": datetime.now(timezone.utc).isoformat(),
            }

            future = producer.send(TOPIC, key=msg_id, value=record)
            meta = future.get(timeout=10)
            logger.info(
                "Sent id=%s → p%d@%d  text=%s…",
                msg_id,
                meta.partition,
                meta.offset,
                text[:40],
            )
            time.sleep(2)
    except KeyboardInterrupt:
        logger.info("Producer interrupted.")
    finally:
        producer.close()
        logger.info("Producer closed.")


if __name__ == "__main__":
    produce_loop()
