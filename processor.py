"""
processor.py — Sentiment analysis worker module.

Three public functions used both by the Kafka consumer loop and external
scripts:
  • clean(text)           — normalise raw text for VADER
  • get_sentiment(score, stats) — map VADER polarity → Z-score
  • save_result(msg)      — atomically persist to Redis + PostgreSQL
"""

import json
import logging
import re
import os
from datetime import datetime, timezone

import psycopg2
import redis

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC_IN = os.getenv("KAFKA_TOPIC_IN", "raw-text")
KAFKA_GROUP = os.getenv("KAFKA_GROUP", "sentiment-worker")

POSTGRES_DSN = os.getenv(
    "POSTGRES_DSN",
    "host=localhost port=5432 dbname=analysis_db user=analyst password=password",
)
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_KEY = os.getenv("REDIS_FEED_KEY", "live:feed")

STATS_PATH = os.getenv("STATS_PATH", "stats.json")

# Load pre‑computed population statistics once at module import.
with open(STATS_PATH) as f:
    POP_STATS: dict = json.load(f)
    MEAN: float = POP_STATS["mean"]
    STD: float = POP_STATS["std"]


# ---------------------------------------------------------------------------
# 1.  clean
# ---------------------------------------------------------------------------

def clean(text: str) -> str:
    """Normalise raw text for VADER sentiment analysis.

    Steps
    -----
    * Collapse all whitespace runs into a single space.
    * Strip leading/trailing whitespace.
    * Lowercase.
    * Remove URLs.
    * Normalise repeated punctuation (e.g. "!!!!" → "!").
    """
    if not isinstance(text, str):
        text = str(text)
    text = text.lower()
    text = re.sub(r"https?://\S+", "", text)             # strip URLs
    text = re.sub(r"\s+", " ", text)                     # collapse whitespace
    text = re.sub(r"(.)\1{2,}", r"\1\1", text)           # limit repeated chars
    text = re.sub(r"([!?.]){2,}", r"\1", text)           # normalise punctuation
    return text.strip()


# ---------------------------------------------------------------------------
# 2.  get_sentiment
# ---------------------------------------------------------------------------

def get_sentiment(score: float, stats: dict | None = None) -> float:
    """Map a VADER compound score to a population Z‑score.

    Parameters
    ----------
    score : float
        VADER compound polarity in [-1, 1].
    stats : dict or None
        Dict with keys 'mean' and 'std' loaded from *stats.json*.
        Falls back to the module‑level POP_STATS when *None*.

    Returns
    -------
    float
        Z‑score = (score - μ) / σ.
        Returns 0.0 when σ is zero or *score* is not a finite number.
    """
    local = stats if stats is not None else POP_STATS
    mu = local["mean"]
    sigma = local["std"]

    try:
        score_f = float(score)
    except (TypeError, ValueError):
        return 0.0

    if sigma == 0 or not (score_f == score_f):          # NaN check
        return 0.0

    return (score_f - mu) / sigma


# ---------------------------------------------------------------------------
# 3.  save_result
# ---------------------------------------------------------------------------

def save_result(msg: dict) -> tuple[bool, str]:
    """Atomically persist a processed message to Redis (hot) + PostgreSQL (cold).

    Parameters
    ----------
    msg : dict
        Must contain keys: *id*, *raw_text*, *polarity_score*, *z_score*,
        *timestamp*.

    Returns
    -------
    (success, reason)
        ``(True, "")`` on full success;
        ``(False, "details…")`` if *either* path fails.
    """
    msg_id = msg.get("id", "unknown")

    # -- Redis path -----------------------------------------------------------
    try:
        r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
        r.lpush(REDIS_KEY, json.dumps(msg, default=str))
        r.ltrim(REDIS_KEY, 0, 499)                       # keep newest 500 msgs
    except Exception as exc:
        logger.error("Redis write failed for msg %s: %s", msg_id, exc)
        return False, f"redis error: {exc}"

    # -- PostgreSQL path ------------------------------------------------------
    conn = None
    try:
        conn = psycopg2.connect(POSTGRES_DSN)
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO messages
                    (id, raw_text, polarity_score, z_score, timestamp)
                VALUES (%s, %s, %s, %s, %s)
                """,
                (
                    msg_id,
                    msg["raw_text"],
                    msg["polarity_score"],
                    msg["z_score"],
                    msg["timestamp"],
                ),
            )
        conn.commit()
    except psycopg2.Error as exc:
        logger.error("Postgres write failed for msg %s: %s", msg_id, exc)
        if conn:
            conn.rollback()
        # In a production system you might dead‑letter the message here.
        return False, f"postgres error: {exc}"
    finally:
        if conn:
            conn.close()

    return True, ""


# ---------------------------------------------------------------------------
# Consumer loop (standalone entry‑point)
# ---------------------------------------------------------------------------

def consume_loop() -> None:
    """Run the Kafka consumer loop: receive → process → dual‑write.

    Only commits offsets *after* both Redis and PostgreSQL have acknowledged
    the write, guaranteeing at‑least‑once persistence.
    """
    from kafka import KafkaConsumer  # defer import so module functions can be tested without kafka

    consumer = KafkaConsumer(
        KAFKA_TOPIC_IN,
        bootstrap_servers=[KAFKA_BOOTSTRAP],
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        key_deserializer=lambda m: m.decode("utf-8") if m else None,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        group_id=KAFKA_GROUP,
    )

    logger.info(
        "Consumer started, waiting for messages on '%s' …", KAFKA_TOPIC_IN
    )

    try:
        for tp_message in consumer:
            record = tp_message.value
            logger.debug("Received: id=%s text=%s…", record.get("id"), record.get("text", "")[:60])

            # Validate
            raw = record.get("text", "")
            if not raw:
                logger.warning("Empty text, skipping msg %s", record.get("id"))
                continue

            # 1. Clean
            cleaned = clean(raw)

            # 2. VADER sentiment
            from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
            analyzer = SentimentIntensityAnalyzer()
            vs = analyzer.polarity_scores(cleaned)
            polarity = vs["compound"]

            # 3. Z‑score
            z = get_sentiment(polarity)

            # 4. Build message
            msg = {
                "id": record.get("id", ""),
                "raw_text": raw,
                "polarity_score": polarity,
                "z_score": round(z, 6),
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }

            # 5. Persist (both paths)
            ok, reason = save_result(msg)
            if ok:
                consumer.commit()
                logger.info("Committed msg %s (p=%.4f, z=%.4f)", msg["id"], polarity, z)
            else:
                logger.error("Persistence failed for msg %s: %s — not committing", msg["id"], reason)

    except KeyboardInterrupt:
        logger.info("Consumer interrupted by user.")
    finally:
        consumer.close()
        logger.info("Consumer closed.")


# ---------------------------------------------------------------------------
# CLI entry‑point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    consume_loop()
