.PHONY: help up down restart ps logs clean test dbt-build

.DEFAULT_GOAL := help

help: ## Bütün mövcud əmrləri göstərir (default, sadəcə "make" yazsan da bura düşür)
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-12s\033[0m %s\n", $$1, $$2}'

up: ## Bütün servisləri arxa fonda ayağa qaldırır
	docker compose up -d

down: ## Bütün servisləri dayandırır (data qalır)
	docker compose down

restart: ## Dayandırıb yenidən ayağa qaldırır
	docker compose down
	docker compose up -d

ps: ## Servislərin statusunu göstərir
	docker compose ps

logs: ## Bütün servislərin loglarını canlı göstərir
	docker compose logs -f

clean: ## Tam təmizləyir (volume-lar da silinir — data itir, diqqətli ol)
	docker compose down -v

test: ## Python unit testlərini işlədir
	pytest tests/

dbt-build: ## ClickHouse modellərini qurur və bütün data quality testlərini işlədir
	DBT_PROFILES_DIR=transformation dbt build --project-dir transformation
