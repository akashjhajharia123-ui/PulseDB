install:
	cd backend && python -m pip install -e '.[dev]'
test:
	cd backend && pytest -q
lint:
	cd backend && ruff check app tests
typecheck:
	cd backend && mypy app
evals:
	python scripts/run_evals.py
frontend:
	cd frontend && npm run lint && npm run typecheck && npm run build
