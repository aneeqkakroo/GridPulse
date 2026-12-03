# GridPulse: common commands. Run `make` or `make help` to list them.
.DEFAULT_GOAL := help
SPARK_IMAGE := gridpulse-spark

.PHONY: help setup up down ps logs test test-producers test-spark lint chaos chaos-check psql reset

help: ## List the available commands
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "} {printf "  make %-15s %s\n", $$1, $$2}'

setup: ## First-time setup: .env with random passwords + local venv for tests
	@test -f .env || sed "s/change_me/$$(openssl rand -hex 12)/g" .env.example > .env
	@test -d .venv || python3 -m venv .venv
	.venv/bin/pip install -q -r requirements.txt -r requirements-dev.txt
	@echo "Setup done. Next: make up"

up: ## Start the whole pipeline (builds images on first run)
	docker compose up -d --build
	@echo "Grafana:  http://localhost:3000   Kafka UI: http://localhost:8080   Spark UI: http://localhost:4040"

down: ## Stop everything (data, checkpoints and the database are kept)
	docker compose down

ps: ## Show the status of every service
	docker compose ps

logs: ## Follow logs from producers and Spark
	docker compose logs -f producer-elexon producer-carbon spark

test: test-producers test-spark ## Run all tests

test-producers: ## Producer tests (local venv, no Java needed)
	.venv/bin/python -m pytest tests/producers -q

test-spark: ## Spark tests (inside the Spark image, which has Java)
	docker compose build -q spark
	docker run --rm -v "$(CURDIR):/opt/gridpulse" -w /opt/gridpulse --entrypoint "" $(SPARK_IMAGE) \
		python3 -m pytest tests/streaming -q -p no:cacheprovider

lint: ## Lint with ruff
	.venv/bin/ruff check .

chaos: ## Send malformed, invalid, duplicate and late data into the pipeline
	docker compose run --rm --no-deps producer-elexon python producers/chaos.py

chaos-check: ## Verify the pipeline handled the chaos (PASS/FAIL per defence)
	@./scripts/chaos_check.sh

psql: ## Open a SQL shell on the serving database
	docker exec -it postgres sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"'

reset: ## DANGER: delete ALL data (Kafka, Postgres, Parquet, checkpoints) and start clean
	@read -p "Delete all GridPulse data? [y/N] " ans && [ "$$ans" = y ]
	docker compose down -v
	rm -rf data checkpoints
