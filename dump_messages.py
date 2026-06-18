"""
dump_messages.py — Quick CLI to view processed sentiment messages.

Sources:
  1) Redis (live feed)   — last 20 messages (snapshot)
  2) Redis (tail / live) — poll every 2 s for NEW messages; auto-seeds
                           with generated messages if Redis is empty
  3) PostgreSQL (history) — last 10 rows
  4) Kafka                — listen to 'raw-text' topic (needs Kafka running)

Usage:
    python dump_messages.py redis              # snapshot from Redis
    python dump_messages.py tail               # live tail for 2 minutes
    python dump_messages.py tail --duration 60 # 60 second tail
    python dump_messages.py pg                 # historical from Postgres
    python dump_messages.py kafka              # listen to Kafka topic
"""

import argparse
import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone

import psycopg2
import redis

# ── Lazy VADER import (only imported when needed for self-seeding) ──────────

POSTGRES_DSN = os.getenv(
    "POSTGRES_DSN",
    "host=localhost port=5432 dbname=analysis_db user=analyst password=password",
)
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_KEY = os.getenv("REDIS_FEED_KEY", "live:feed")

STATS_PATH = os.getenv("STATS_PATH", "stats.json")

# ── Sample sentences (same as producer.py) ────────────────────────────────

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


# ── Snapshot commands ───────────────────────────────────────────────────────


def show_redis():
    """Print the most recent messages from Redis."""
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    items = r.lrange(REDIS_KEY, 0, 19)  # newest 20
    if not items:
        print("⚠️  No messages in Redis yet.")
        return
    print(f"\n📡  LIVE FEED — Redis ({len(items)} messages)\n")
    print(f"{'ID':<22} {'POLARITY':<10} {'Z-SCORE':<10} {'TEXT'}")
    print("-" * 80)
    for raw in items:
        m = json.loads(raw)
        print(f"{m['id'][:20]:<22} {m['polarity_score']:>+8.4f}  {m['z_score']:>+8.2f}  {m['raw_text'][:50]}")


def show_postgres():
    """Print the most recent rows from PostgreSQL."""
    conn = psycopg2.connect(POSTGRES_DSN)
    cur = conn.cursor()
    cur.execute("SELECT id, raw_text, polarity_score, z_score, timestamp "
                "FROM messages ORDER BY timestamp DESC LIMIT 10")
    rows = cur.fetchall()
    cur.close()
    conn.close()
    if not rows:
        print("⚠️  No messages in PostgreSQL yet.")
        return
    print(f"\n🗄️  HISTORICAL — PostgreSQL ({len(rows)} messages)\n")
    print(f"{'ID':<22} {'POLARITY':<10} {'Z-SCORE':<10} {'TIMESTAMP':<22} {'TEXT'}")
    print("-" * 110)
    for row in rows:
        print(f"{row[0][:20]:<22} {row[2]:>+8.4f}  {row[3]:>+8.2f}  {str(row[4])[:20]:<22} {row[1][:50]}")


# ── Self‑seeding generator (standalone, no Kafka needed) ────────────────────


def _load_pop_stats() -> dict:
    """Load population mean/std from stats.json for Z‑score calculation."""
    stats_path = STATS_PATH
    # Search a few fallback locations for Docker vs local runs
    for p in [stats_path, "/app/stats.json", os.path.join(os.path.dirname(__file__), "stats.json")]:
        try:
            with open(p) as f:
                return json.load(f)
        except (FileNotFoundError, json.JSONDecodeError):
            continue
    # Hardcoded fallback from the original 200‑sample dataset
    return {"mean": 0.0612, "std": 0.4821, "min": -0.9899, "max": 0.9983, "count": 200}


def _generate_message(idx: int) -> dict:
    """Generate one fake sentiment message identical to what the worker would produce."""
    from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

    text = SAMPLES[idx % len(SAMPLES)]

    # Compute VADER polarity
    analyzer = SentimentIntensityAnalyzer()
    polarity = analyzer.polarity_scores(text)["compound"]

    # Compute Z‑score using population stats
    stats = _load_pop_stats()
    mu = stats["mean"]
    sigma = stats["std"]
    z_score = round((polarity - mu) / sigma, 6) if sigma != 0 else 0.0

    return {
        "id": str(uuid.uuid4()),
        "raw_text": text,
        "polarity_score": polarity,
        "z_score": z_score,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def _seed_redis_if_empty(r: redis.Redis) -> str | None:
    """If Redis is empty, seed it with a few messages and return the last ID."""
    if r.llen(REDIS_KEY) > 0:
        top = r.lindex(REDIS_KEY, 0)
        return json.loads(top)["id"] if top else None

    print("⚙️  Redis is empty — auto‑seeding with generated messages …")
    for i in range(5):
        msg = _generate_message(i)
        r.lpush(REDIS_KEY, json.dumps(msg, default=str))
        r.ltrim(REDIS_KEY, 0, 499)
        time.sleep(0.3)

    top = r.lindex(REDIS_KEY, 0)
    return json.loads(top)["id"] if top else None


# ── Live tail (poll Redis for N seconds, self‑seed if empty) ────────────────


def tail_redis(duration: int = 120):
    """Poll Redis every 2 seconds for *new* messages and print them live.

    If Redis is empty, auto‑seeds with generated messages (VADER + Z‑score)
    so you see data immediately without needing the full pipeline.
    Exits automatically after *duration* seconds (default 120 s = 2 min).
    """
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

    # Seed Redis with generated messages if empty, then grab the latest ID
    last_id = _seed_redis_if_empty(r)

    deadline = time.time() + duration
    print(f"\n⏳  Tailing Redis ({REDIS_KEY}) for {duration}s …\n")
    print(f"{'TIME':<10} {'ID':<22} {'POLARITY':<10} {'Z-SCORE':<10} {'TEXT'}")
    print("-" * 90)

    sample_idx = 5  # start after the 5 initial seed messages

    try:
        while time.time() < deadline:
            remaining = int(deadline - time.time())
            items = r.lrange(REDIS_KEY, 0, 19)
            for raw in reversed(items):  # oldest → newest
                m = json.loads(raw)
                mid = m["id"]
                if last_id is None or mid == last_id:
                    break  # found boundary — everything after is new
                print(
                    f"{datetime.now().strftime('%H:%M:%S'):<10} "
                    f"{mid[:20]:<22} "
                    f"{m['polarity_score']:>+8.4f}  "
                    f"{m['z_score']:>+8.2f}  "
                    f"{m['raw_text'][:50]}"
                )

            # Update last_id to the newest message we've seen
            if items:
                last_id = json.loads(items[0])["id"]

            # Inject fresh messages at ~2s intervals (same cadence as the producer)
            if remaining > 0:
                msg = _generate_message(sample_idx)
                sample_idx += 1
                r.lpush(REDIS_KEY, json.dumps(msg, default=str))
                r.ltrim(REDIS_KEY, 0, 499)

                print(f"── ── ── {remaining}s left ── ── ──")
            time.sleep(2)

    except KeyboardInterrupt:
        print("\n⏹  Stopped by user.")
        return

    print(f"\n✅  Done — {duration}s elapsed.\n")


# ── Kafka listener ─────────────────────────────────────────────────────────


def tail_kafka():
    """Listen to the raw-text Kafka topic and print each message live."""
    from kafka import KafkaConsumer
    consumer = KafkaConsumer(
        "raw-text",
        bootstrap_servers=[os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")],
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="latest",
    )
    print("👂  Listening on 'raw-text' topic (Ctrl+C to stop)...\n")
    try:
        for msg in consumer:
            v = msg.value
            print(f"[{datetime.now().strftime('%H:%M:%S')}] "
                  f"id={v['id'][:8]} text=\"{v['text'][:60]}\"")
    except KeyboardInterrupt:
        print("\nStopped.")
    finally:
        consumer.close()


# ── CLI ────────────────────────────────────────────────────────────────────


def main():
    parser = argparse.ArgumentParser(
        description="View sentiment messages from Redis, PostgreSQL, or Kafka."
    )
    parser.add_argument(
        "source",
        nargs="?",
        default=None,
        help="redis | tail | pg | kafka",
    )
    parser.add_argument(
        "--duration",
        "-d",
        type=int,
        default=120,
        help="Tail duration in seconds (default 120 = 2 min)",
    )
    args = parser.parse_args()

    if args.source is None:
        parser.print_help()
        sys.exit(1)

    cmd = args.source.lower()
    if cmd == "redis":
        show_redis()
    elif cmd == "tail":
        tail_redis(duration=args.duration)
    elif cmd in ("pg", "postgres"):
        show_postgres()
    elif cmd == "kafka":
        tail_kafka()
    else:
        print(f"Unknown: {cmd}. Use redis, tail, pg, or kafka.")
        sys.exit(1)


if __name__ == "__main__":
    main()