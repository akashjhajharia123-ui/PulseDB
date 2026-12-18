install:
	cd backend && python -m pip install -e '.[dev]'
test:  # SQLite + in-memory broker; set PULSEDB_DATABASE_URL / PULSEDB_TEST_KAFKA for the full suite
	cd backend && pytest -q
lint:
	cd backend && ruff check app tests && ruff format --check app tests
typecheck:
	cd backend && mypy app
chaos:  # needs Postgres + Kafka running (docker compose up -d postgres redpanda)
	PULSEDB_DATABASE_URL=postgresql+asyncpg://pulsedb:pulsedb@localhost:5432/pulsedb python evals/chaos.py
frontend:
	cd frontend && npm run lint && npm run typecheck && npm run build
