SHELL := /bin/bash
export OLTP_DSN ?= postgresql://app:app@localhost:5434/pedidos

.PHONY: help up down migrar conector test lint

help:       ## lista os alvos
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | sed 's/:.*##/\t/'

up:         ## sobe a stack e espera os healthchecks
	docker compose up -d --wait

down:       ## derruba tudo e apaga os volumes
	docker compose down -v

migrar:     ## aplica as migrações do OLTP
	python oltp/migrar.py

conector:   ## registra (ou atualiza) o conector do Debezium
	curl -fsS -X PUT -H 'Content-Type: application/json' --data @debezium/connector.json \
	    localhost:8083/connectors/outbox/config > /dev/null
	@until curl -fs localhost:8083/connectors/outbox/status | grep -q '"state":"RUNNING".*"state":"RUNNING"'; do sleep 1; done
	@echo "conector outbox: RUNNING"

test:       ## testes (precisam do Postgres no ar)
	pytest -q tests

lint:       ## ruff
	ruff check .
