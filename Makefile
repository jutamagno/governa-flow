.PHONY: up up-lite seed demo benchmark test down logs

COMPOSE = docker compose -f infra/docker-compose.yml
COMPOSE_FULL = $(COMPOSE) --profile full

## start all infrastructure (without OpenMetadata)
up:
	$(COMPOSE) up -d
	@echo "Waiting for services to be healthy..."
	$(COMPOSE) wait postgres kafka localstack ollama
	@echo "Infrastructure ready."

## start full stack including OpenMetadata (requires ~16 GB RAM)
up-full:
	$(COMPOSE_FULL) up -d
	@echo "Waiting for services to be healthy (OpenMetadata may take 3-5 min)..."
	$(COMPOSE_FULL) wait postgres kafka localstack ollama openmetadata

## generate synthetic data and publish schema events
seed:
	python data_generator/generate_banking_data.py

## run the full governance flow end-to-end
demo:
	python scripts/run_demo.py

## run baseline vs. agent comparison
benchmark:
	python benchmark/generate_scenarios.py
	python benchmark/run_benchmark.py

## run all tests
test:
	pytest tests/ -v --tb=short --cov=governa --cov-report=term-missing

## start API server
api:
	uvicorn api.main:app --reload --host 0.0.0.0 --port 8000

## stream logs from all services
logs:
	$(COMPOSE) logs -f

## tear down everything including volumes
down:
	$(COMPOSE_FULL) down -v
