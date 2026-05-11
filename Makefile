.PHONY: help up down build run test shell clean reset logs psql

# Mostra os comandos disponíveis
help:
	@echo ""
	@echo "Comandos disponíveis:"
	@echo ""
	@echo "  make up        - Sobe Postgres + Spark (primeira vez constrói imagem)"
	@echo "  make down      - Para os containers (mantém dados do Postgres)"
	@echo "  make build     - (re)Constrói a imagem do Spark"
	@echo "  make run       - Roda o pipeline ponta a ponta"
	@echo "  make test      - Roda a suíte de testes"
	@echo "  make shell     - Abre shell bash dentro do container Spark"
	@echo "  make psql      - Abre cliente psql conectado no Postgres"
	@echo "  make logs      - Tail de logs dos containers"
	@echo "  make clean     - Para containers e remove camada Delta de saída"
	@echo "  make reset     - DESTRÓI tudo (containers, volumes, dados)"
	@echo ""

up:
	docker compose up -d
	@echo ""
	@echo "Aguardando Postgres ficar pronto..."
	@docker compose exec -T postgres sh -c 'until pg_isready -U mobato_user -d mobato; do sleep 1; done' 2>/dev/null
	@echo "Pronto! Conectividade:"
	@docker compose exec -T postgres psql -U mobato_user -d mobato -c "SELECT 'oficinas' AS tabela, COUNT(*) FROM mobato.oficinas UNION ALL SELECT 'oficinas_historico', COUNT(*) FROM mobato.oficinas_historico UNION ALL SELECT 'vendas_oficina', COUNT(*) FROM mobato.vendas_oficina;"

down:
	docker compose down

build:
	docker compose build spark

run:
	docker compose exec spark env PYTHONPATH=src python3 -m pipeline.run

test:
	docker compose exec spark pytest tests/ -v

shell:
	docker compose exec spark bash

psql:
	docker compose exec postgres psql -U mobato_user -d mobato

logs:
	docker compose logs -f --tail=100

clean:
	docker compose down
	rm -rf output/*

reset:
	docker compose down -v
	rm -rf output/*
	@echo "Ambiente totalmente limpo. Próximo 'make up' recria do zero."
