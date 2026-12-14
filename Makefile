SHELL := /bin/bash
export OLTP_DSN ?= postgresql://app:app@localhost:5434/pedidos

.PHONY: help up down migrar conector stack trafego reconciliar latencia e2e test lint wal caos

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

stack:      ## tudo do zero: containers, migrações e conector
	$(MAKE) up migrar conector

trafego:    ## tráfego contínuo (TAXA pedidos/s, PEDIDOS para parar)
	python traffic/gerar.py --taxa $(or $(TAXA),100) --pedidos $(or $(PEDIDOS),0)

reconciliar: ## compara OLTP x OLAP por janela e grava em olap.reconciliation_runs
	python reconciler/reconciliar.py --desde $(or $(DESDE),2h) --esperar $(or $(ESPERAR),0)

latencia:   ## p95 commit -> ClickHouse a ~500 eventos/s (falha acima de 5 s)
	python tests/e2e/latencia.py

e2e:        ## critério de aceite: 50 mil pedidos, reconciliação com divergência zero
	python traffic/gerar.py --taxa 1000 --pedidos 50000 --atraso 2
	python reconciler/reconciliar.py --desde 3h --atraso 30 --esperar 180

wal:        ## retenção de WAL por slot; sai com 1 acima de LIMITE_MB (padrão 1024)
	./ops/vigiar_wal.sh

caos:       ## derruba SERVICO (connect|redpanda) por SEGUNDOS com tráfego e reconcilia
	./chaos/derrubar.sh $(or $(SERVICO),connect) $(or $(SEGUNDOS),120)

test:       ## testes (precisam do Postgres no ar)
	pytest -q tests

lint:       ## ruff
	ruff check .
