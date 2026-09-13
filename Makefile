.PHONY: help up down restart ps logs clean test dbt-build

.DEFAULT_GOAL := help

help: ## Show all available commands (default target)
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-12s\033[0m %s\n", $$1, $$2}'

up: ## Start all services in the background
	docker compose up -d

down: ## Stop all services and preserve data
	docker compose down

restart: ## Stop and start all services
	docker compose down
	docker compose up -d

ps: ## Show service status
	docker compose ps

logs: ## Follow logs from all services
	docker compose logs -f

clean: ## Delete containers and data volumes (destructive)
	docker compose down -v

test: ## Run Python unit tests
	pytest tests/

dbt-build: ## Build ClickHouse models and run dbt tests in Airflow
	docker compose exec airflow-scheduler bash -lc 'DBT_PROFILES_DIR=/opt/airflow/project/transformation DBT_TARGET_PATH=/tmp/citibike-dbt/target DBT_LOG_PATH=/tmp/citibike-dbt/logs /opt/dbt/bin/dbt build --project-dir /opt/airflow/project/transformation'
