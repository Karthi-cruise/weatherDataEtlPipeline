# AURORA-WX — One-command builds
.PHONY: install infra-up infra-down ingest-sample api-run test lint clean

install:
	pip install -r requirements.txt

infra-up:
	docker-compose up -d
	@echo "Waiting for Kafka..."
	@sleep 15

infra-down:
	docker-compose down

ingest-sample:
	python samples/replay_events.py

api-run:
	python -m api.app

test:
	pytest tests/ -v --cov=. --cov-report=term-missing

lint:
	ruff check . && black --check .

format:
	black . && ruff check --fix .

clean:
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete 2>/dev/null || true
