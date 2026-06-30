# Operação Maracanã — orquestração local.
# Por enquanto só os alvos de infraestrutura (broker). Conforme as fases avançam,
# adicionamos: data, schemas, produce, bronze, silver, gold, checks, dashboard, demo.

SHELL := /bin/bash

UV := uv run
RAW_DIR := $(abspath data/raw)
N_SESSIONS ?= 500

.DEFAULT_GOAL := help

.PHONY: help setup up down logs ps health schemas data produce bronze silver gold pipeline demo dashboard checks evolution test clean-data

help: ## Lista os alvos disponíveis
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

setup: ## Instala dependências Python (uv) e cria .env
	uv sync --extra dev
	@test -f .env || cp env.example .env

up: ## Sobe Redpanda + Console e aguarda ficar saudável
	docker compose up -d
	@echo "Aguardando Redpanda ficar saudável..."
	@until docker compose exec -T redpanda rpk cluster health 2>/dev/null | grep -qE 'Healthy:.+true'; do sleep 2; done
	@echo "Redpanda OK. Console em http://localhost:8080"

down: ## Derruba os containers (mantém o volume de dados)
	docker compose down

logs: ## Segue os logs do Redpanda
	docker compose logs -f redpanda

ps: ## Mostra o status dos containers
	docker compose ps

health: ## Checa a saúde do cluster Redpanda
	docker compose exec -T redpanda rpk cluster health

schemas: ## Registra os contratos no Schema Registry (compat BACKWARD)
	$(UV) python -m maracana.producer.schema_registry

data: ## Gera os datasets sintéticos (gerador local). N_SESSIONS=500
	@test -f $(RAW_DIR)/player_events.jsonl || \
		$(UV) python generate_all.py --output-dir $(RAW_DIR) --n-sessions $(N_SESSIONS)

produce: ## Publica os JSONL nos tópicos (valida contra contrato). RATE=0
	$(UV) python -m maracana.producer.produce $(if $(RATE),--rate $(RATE),) $(if $(MAX_EVENTS),--max-events $(MAX_EVENTS),)

bronze: ## Consome dos tópicos e persiste a Bronze imutável (Parquet)
	$(UV) python -m maracana.bronze.sink

silver: ## Roda o dataflow de streaming Silver (Bytewax) e persiste as tabelas
	$(UV) python -m maracana.silver.run

gold: ## Recomputa a Gold (batch DuckDB sobre a Bronze): fonte da verdade
	$(UV) python -m maracana.gold.run

pipeline: ## Pipeline completo: produce → bronze → silver → gold
	$(MAKE) produce
	$(MAKE) bronze
	$(MAKE) silver
	$(MAKE) gold

demo: ## Demo end-to-end: infra + dados + pipeline + validação (requer Docker)
	$(MAKE) setup
	$(MAKE) up
	$(MAKE) schemas
	$(MAKE) data N_SESSIONS=$(N_SESSIONS)
	$(MAKE) pipeline
	$(MAKE) checks
	$(MAKE) evolution
	$(MAKE) test
	@echo ""
	@echo "✅ Demo completa."
	@echo "   make dashboard  → http://localhost:8501"
	@echo "   Redpanda Console → http://localhost:8080"

dashboard: ## Sobe o dashboard de servimento (Streamlit) em http://localhost:8501
	@lsof -ti:8501 | xargs kill -9 2>/dev/null || true
	$(UV) streamlit run src/maracana/dashboard/app.py --server.fileWatcherType poll

checks: ## Roda data quality checks (F5) sobre Bronze/Silver/Gold + runtime
	$(UV) python -m maracana.observability.run

evolution: ## Demonstra evolução network_type v1→v2 end-to-end (F6)
	$(UV) python -m maracana.evolution.demo

test: ## Roda testes (contrato, Silver, schema evolution)
	$(UV) pytest tests/ -q

clean-data: ## Remove o data lake local (raw/bronze/silver/gold)
	rm -rf data/bronze data/silver data/gold
