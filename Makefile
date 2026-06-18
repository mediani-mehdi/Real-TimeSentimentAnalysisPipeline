.PHONY: build up down logs clean help test
.PHONY: generate-stats producer worker dashboard

# ── Docker Compose ────────────────────────────────────────────────────────

build:
	docker compose build

up:
	docker compose up -d

down:
	docker compose down

logs:
	docker compose logs -f

clean:
	docker compose down -v

# ── Pre‑deployment ────────────────────────────────────────────────────────

generate-stats:
	python generate_stats.py

# ── Local development (without Docker) ────────────────────────────────────

producer:
	python producer.py

worker:
	python processor.py

dashboard:
	streamlit run dashboard.py

# ── Testing ────────────────────────────────────────────────────────────────

test:
	python -m pytest tests/ -v

# ── Help ──────────────────────────────────────────────────────────────────

help:
	@echo "Available commands:"
	@echo ""
	@echo "  make build          — Build all Docker images"
	@echo "  make up             — Start all services (docker compose up -d)"
	@echo "  make down           — Stop all services"
	@echo "  make logs           — Tail logs from all service containers"
	@echo "  make clean          — Stop & remove volumes"
	@echo "  make generate-stats — Run generate_stats.py (pre‑deployment)"
	@echo "  make producer       — Run producer locally (requires Kafka)"
	@echo "  make worker         — Run worker locally (requires all deps)"
	@echo "  make dashboard      — Run Streamlit locally"
	@echo "  make test           — Run pytest suite"
