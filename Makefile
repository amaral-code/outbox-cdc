SHELL := /bin/bash
export OLTP_DSN ?= postgresql://app:app@localhost:5434/pedidos

.PHONY: help up down migrar test lint

help:       ## lista os alvos
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | sed 's/:.*##/\t/'

up:         ## sobe a stack e espera os healthchecks
	docker compose up -d --wait

down:       ## derruba tudo e apaga os volumes
	docker compose down -v

migrar:     ## aplica as migrações do OLTP
	python oltp/migrar.py

test:       ## testes (precisam do Postgres no ar)
	pytest -q tests

lint:       ## ruff
	ruff check .
