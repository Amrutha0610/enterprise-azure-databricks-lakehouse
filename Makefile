.PHONY: install lint unit spark test demo clean

install:
	python3 -m venv .venv
	.venv/bin/pip install -r requirements.txt
	.venv/bin/pip install --no-deps -e .

lint:
	.venv/bin/ruff check .
	.venv/bin/ruff format --check .

unit:
	.venv/bin/pytest tests/unit

spark:
	.venv/bin/pytest tests/spark

test: lint unit spark

demo:
	.venv/bin/lakehouse generate --days 3 --breaking-file
	.venv/bin/lakehouse run
	.venv/bin/lakehouse query sql/analytics.sql
	.venv/bin/lakehouse query sql/operations.sql

# Removes generated data only.
clean:
	rm -rf data
