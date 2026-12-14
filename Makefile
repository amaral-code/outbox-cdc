SHELL := /bin/bash
export OLTP_DSN ?= postgresql://app:app@localhost:5434/pedidos

.PHONY: help up down migrar topicos conector test lint

help:       ## lista os alvos
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | sed 's/:.*##/\t/'

up:         ## sobe a stack e espera os healthchecks
	docker compose up -d --wait

down:       ## derruba tudo e apaga os volumes
	docker compose down -v

migrar:     ## aplica as migrações do OLTP
	python oltp/migrar.py

topicos:    ## cria orders.events com 6 partições (a chave é o order_id: ordem garantida por pedido)
	docker compose exec -T redpanda rpk topic create orders.events -p 6 -r 1 \
	    -c retention.ms=604800000 -c cleanup.policy=delete 2>&1 | grep -v TOPIC_ALREADY_EXISTS || true

conector:   ## registra (ou atualiza) o conector do Debezium (depois de `make topicos`)
	curl -fsS -X PUT -H 'Content-Type: application/json' --data @debezium/connector.json \
	    localhost:8083/connectors/outbox/config > /dev/null
	@until curl -fs localhost:8083/connectors/outbox/status | grep -q '"state":"RUNNING".*"state":"RUNNING"'; do sleep 1; done
	@echo "conector outbox: RUNNING"

test:       ## testes (precisam do Postgres no ar)
	pytest -q tests

lint:       ## ruff
	ruff check .
