# Sentiment Analysis Pipeline

![Dashboard preview](home.png)

A real-time sentiment analysis pipeline built with **Kafka**, **VADER**, **Redis**, **PostgreSQL**, and **Streamlit**. Messages flow from a producer through a Kafka topic, are analysed by a worker (VADER + Z-score normalisation), and persisted to Redis (hot cache) and PostgreSQL (cold storage). A live dashboard and CLI dump tool let you inspect and explore the data.

---

## Architecture

```
┌──────────┐    ┌──────────┐    ┌──────────┐    ┌────────────────────┐
│ Producer │───▶│  Kafka   │───▶│  Worker  │───▶│  Redis (hot)       │
│  (perl)  │    │ raw-text │    │ (VADER)  │    │  + PostgreSQL      │
└──────────┘    └──────────┘    └──────────┘    │       (cold)       │
                                                └────────┬───────────┘
                                                         │
                                              ┌──────────▼───────────┐
                                              │  Dashboard (Streamlit)│
                                              │  Dump CLI (tail)     │
                                              └──────────────────────┘
```

- **Producer** → sends a randomised tweet-like sentence every 2 seconds to `raw-text` Kafka topic
- **Worker** → consumes from Kafka, cleans text, runs VADER sentiment, computes Z-score against population statistics, dual-writes to Redis + PostgreSQL
- **Dashboard** → Streamlit web app with auto-refreshing Live Feed and Historical views
- **Dump CLI** → command-line tool to tail Redis, snapshot, or query PostgreSQL

---

## Services

| Service     | Port(s)     | Description                          |
|-------------|-------------|--------------------------------------|
| Zookeeper   | 2181        | Kafka coordination                   |
| Kafka       | 9092        | Message bus (`raw-text` topic)       |
| PostgreSQL  | 5432        | Persistent message storage           |
| Redis       | 6379        | Live message cache (LIFO, 500 items) |
| Producer    | —           | Generates sample messages            |
| Worker      | —           | Sentiment analysis + dual-write      |
| Dashboard   | 8501        | Streamlit web UI                     |
| Dump        | —           | CLI dump tool (runs on demand)       |

---

## Quick Start

### Prerequisites

- [Docker](https://docs.docker.com/get-docker/)
- [Docker Compose](https://docs.docker.com/compose/install/)

### 1. Start everything

```bash
docker compose up -d
```

This launches all infra services (Zookeeper, Kafka, PostgreSQL, Redis) plus the Producer and Worker. Wait ~15 seconds for Kafka to be fully ready.

### 2. Open the dashboard

Visit **http://localhost:8501**

The dashboard has two views:
- **Live Feed** — polls Redis every 5 seconds; shows sparkline, donut chart, latest scores, and raw message table
- **Historical** — queries PostgreSQL every 10 seconds; shows scatter plot with rolling average, histograms, sentiment composition over time, and a filterable message browser

You can change the refresh rate (5s / 10s / 30s / 60s) in the sidebar.

### 3. Dump live messages (CLI)

Build and run the dump container to tail Redis for 2 minutes:

```bash
docker compose build dump
docker compose run --rm dump
```

If Redis is empty, the dump script automatically **seeds** itself with VADER-analysed messages so you see data immediately.

**Custom duration:**

```bash
docker compose run --rm dump tail --duration 30
```

**Snapshot of latest 20 messages:**

```bash
docker compose run --rm dump redis
```

**Historical from PostgreSQL:**

```bash
docker compose run --rm dump pg
```

---

## Project Structure

```
├── docker-compose.yml          # Service definitions
├── Dockerfile.producer         # Producer image
├── Dockerfile.worker           # Worker image
├── Dockerfile.dashboard        # Dashboard image
├── Dockerfile.dump             # Dump CLI image
├── requirements.txt            # Python dependencies
├── init.sql                    # PostgreSQL schema
├── stats.json                  # Population statistics (μ, σ)
│
├── producer.py                 # Kafka producer (sends text every 2s)
├── processor.py                # Worker: clean → VADER → Z-score → save
├── dashboard.py                # Streamlit web dashboard
├── dump_messages.py            # CLI dump tool (tail, snapshot, pg, kafka)
├── generate_stats.py           # Script to regenerate stats.json
├── main.py                     # Entry point (if used)
│
├── Makefile                    # Convenience commands
└── tests/
    ├── __init__.py
    ├── test_processor.py       # Unit tests for processor
    └── test_producer.py        # Unit tests for producer
```

---

## File-by-File Reference

### [`docker-compose.yml`](docker-compose.yml)

Defines 8 services:
- **Infra**: `zookeeper`, `kafka`, `postgres`, `redis`
- **App**: `producer`, `worker`, `dashboard`
- **Utility**: `dump` — on-demand CLI to view messages

All services inherit environment variables (Kafka bootstrap, Redis host/port/key, PostgreSQL DSN) from the compose file.

### [`producer.py`](producer.py)

Sends a message every 2 seconds to the `raw-text` Kafka topic. Each message contains:
- `id` — UUID v4
- `text` — rotatated sample sentence (20 templates)
- `created_at` — ISO 8601 UTC timestamp

### [`processor.py`](processor.py)

The core worker module with three public functions:

| Function | Purpose |
|----------|---------|
| `clean(text)` | Normalises text: lowercase, strip URLs, collapse whitespace, limit repeated chars/punctuation |
| `get_sentiment(score, stats)` | Maps VADER compound → Z-score using population mean/std from `stats.json` |
| `save_result(msg)` | Atomically pushes to Redis (LPUSH + LTRIM 500) and INSERTs to PostgreSQL |

The `consume_loop()` function ties it all together: consume from Kafka → clean → VADER → Z-score → dual-write → commit offset.

### [`dashboard.py`](dashboard.py)

Streamlit app with two auto-refreshing views:

**Live Feed** (Redis, refreshes every `refresh_speed` seconds):
- KPI row: count, avg polarity, sentiment split, latest score
- Polarity sparkline (last 30 messages, colour-coded)
- Sentiment donut chart
- Metric cards for the 8 latest messages
- Raw data table

**Historical** (PostgreSQL, refreshes every `refresh_speed` seconds):
- KPI row: total, mean polarity, std, pos/neg/neu split, mean Z-score
- Polarity over time scatter + rolling MA(10)
- Z-score histogram + polarity histogram
- Sentiment composition stacked area (resampled by min/hour)
- Filterable message browser (polarity range slider + text search)

Configure refresh rate in the sidebar (5 / 10 / 30 / 60 seconds).

### [`dump_messages.py`](dump_messages.py)

Command-line utility to view messages from various sources:

```bash
python dump_messages.py tail                # Poll Redis for 2 minutes
python dump_messages.py tail --duration 60  # Custom duration
python dump_messages.py redis               # Snapshot of latest 20 messages
python dump_messages.py pg                  # Last 10 rows from PostgreSQL
python dump_messages.py kafka               # Listen to raw-text Kafka topic
```

When Redis is empty, `tail` **auto-seeds** with VADER-analysed messages — it runs the same sentiment computation as the worker, so you get realistic data immediately without needing the full pipeline.

### [`Dockerfile.dump`](Dockerfile.dump)

Minimal `python:3.11-slim` image:
- Installs system deps (gcc, libpq-dev) for psycopg2
- Installs Python deps from `requirements.txt`
- Copies `dump_messages.py` + `stats.json`
- Default command: `tail --duration 120`

### [`stats.json`](stats.json)

Pre-computed population statistics from 200 sample messages:

```json
{
  "mean": 0.0612,
  "std": 0.4821,
  "min": -0.9899,
  "max": 0.9983,
  "count": 200
}
```

Used by the worker and dump script for Z-score normalisation: `Z = (VADER_score - μ) / σ`.

### [`generate_stats.py`](generate_stats.py)

Script to regenerate `stats.json` from a larger or custom dataset. Run it when you update the sample sentences.

### [`init.sql`](init.sql)

PostgreSQL DDL:

```sql
CREATE TABLE IF NOT EXISTS messages (
    id            TEXT PRIMARY KEY,
    raw_text      TEXT NOT NULL,
    polarity_score DOUBLE PRECISION,
    z_score       DOUBLE PRECISION,
    timestamp     TIMESTAMPTZ DEFAULT NOW()
);
```

### [`requirements.txt`](requirements.txt)

```
kafka-python==2.0.2
psycopg2-binary==2.9.9
redis==5.1.1
vaderSentiment==3.3.2
streamlit==1.36.0
pandas==2.2.2
plotly==5.24.0
```

---

## CLI Reference

### Dump tool

```bash
docker compose run --rm dump [subcommand] [options]
```

| Subcommand | Description | Default duration |
|------------|-------------|------------------|
| `tail` | Poll Redis every 2s, show new messages, auto-seed if empty | 120s |
| `redis` | Snapshot latest 20 messages, then exit | — |
| `pg` | Query last 10 rows from PostgreSQL, then exit | — |
| `kafka` | Listen to `raw-text` Kafka topic live | — |

Options:
- `--duration` / `-d` — tail duration in seconds (tail only)

### Makefile

```bash
make up        # docker compose up -d
make down      # docker compose down
make build     # docker compose build
make logs      # docker compose logs -f
make test      # run unit tests
make dump      # docker compose run --rm dump
make clean     # docker compose down -v (removes volumes)
```

---

## Development

### Run tests

```bash
# Inside container (requires docker compose up -d first)
docker compose exec worker python -m pytest tests/ -v

# Locally (with Python 3.11+ and deps installed)
pip install -r requirements.txt
pytest tests/ -v
```

### Regenerate stats

```bash
python generate_stats.py --output stats.json --samples 500
```

### Run dump locally

```bash
# Requires Redis running locally on port 6379
python dump_messages.py tail
python dump_messages.py redis
python dump_messages.py pg       # requires PostgreSQL
python dump_messages.py kafka    # requires Kafka
```

---

## Troubleshooting

| Symptom | Likely cause | Fix |
|---------|-------------|-----|
| Dashboard shows "No messages in Redis" | Redis is empty | Run `docker compose run --rm dump` (auto-seeds) or start producer + worker |
| Dashboard shows "connection already closed" | Pre-existing bug (now fixed) | Rebuild dashboard: `docker compose up -d --build dashboard` |
| Kafka consumer not receiving messages | Kafka not fully ready on first start | Wait 15s, then `docker compose restart worker` |
| PostgreSQL connection refused | Postgres not ready | Check logs: `docker compose logs postgres` |
| Dump shows only countdowns, no data | Redis empty and no auto-seed | Rebuild dump: `docker compose build dump` |