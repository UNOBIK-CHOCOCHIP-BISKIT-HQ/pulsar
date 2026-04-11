.PHONY: help up down install bootstrap produce consume demo demo-auto compile capstone-experiments reproduce-paper fault-matrix incident-replay schema-gate test lint typecheck

help:
	@echo "Targets:"
	@echo "  make up           - Start Pulsar standalone in Docker"
	@echo "  make down         - Stop and remove Pulsar container + volume"
	@echo "  make install      - Install this project in editable mode"
	@echo "  make bootstrap    - Create tenant/namespace/topic"
	@echo "  make produce      - Send sample JSON messages"
	@echo "  make consume      - Read sample JSON messages"
	@echo "  make demo         - Run interactive CLI demo"
	@echo "  make demo-auto    - Run non-interactive CLI demo"
	@echo "  make capstone-experiments - Run one-click benchmark + scanner + guardrail suite"
	@echo "  make reproduce-paper       - Reproduce report artifacts"
	@echo "  make fault-matrix          - Execute scripted fault matrix"
	@echo "  make incident-replay       - Run flight recorder + replay demo"
	@echo "  make schema-gate           - Run schema risk gate"
	@echo "  make test                  - Run test suite"
	@echo "  make lint                  - Run ruff linter"
	@echo "  make typecheck             - Run mypy type checker"
	@echo "  make compile    - Compile Python sources"

up:
	docker compose up -d

down:
	docker compose down -v

install:
	python -m pip install -e .

bootstrap:
	pulsar-lab bootstrap --tenant acme --namespace retail --topic orders --partitions 4

produce:
	pulsar-lab produce --topic persistent://acme/retail/orders --count 20 --interval-ms 100

consume:
	pulsar-lab consume --topic persistent://acme/retail/orders --subscription orders-sub --max-messages 20

demo:
	bash scripts/cli_demo.sh

demo-auto:
	DEMO_NON_INTERACTIVE=1 bash scripts/cli_demo.sh

capstone-experiments:
	bash scripts/run_experiments.sh

reproduce-paper:
	bash scripts/reproduce_paper_results.sh

fault-matrix:
	bash scripts/run_fault_matrix.sh

incident-replay:
	bash scripts/incident_replay_demo.sh

compile:
	python -m compileall src

schema-gate: ## Run schema risk gate
	PYTHONPATH=src python scripts/ci_schema_gate.py \
	  --old-schema schemas/order_event_v1.json \
	  --new-schema schemas/order_event_v2.json \
	  --registry configs/downstream_registry.json

test:
	python -m pytest tests/ -v

lint:
	python -m ruff check src/ tests/ benchmarks/

typecheck:
	python -m mypy src/
