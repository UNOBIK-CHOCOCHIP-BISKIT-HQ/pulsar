BOLD   := \033[1m
CYAN   := \033[36m
GREEN  := \033[32m
YELLOW := \033[33m
BLUE   := \033[34m
RESET  := \033[0m

.PHONY: help up down install init doctor bootstrap produce consume demo demo-auto \
        showcase compile capstone-experiments reproduce-paper fault-matrix incident-replay \
        schema-gate watch test lint typecheck docs

help:
	@printf "$(BOLD)Pulsar Lab — available targets$(RESET)\n\n"
	@printf "$(CYAN)$(BOLD)Infrastructure$(RESET)\n"
	@printf "  $(GREEN)make up$(RESET)                Start Pulsar standalone in Docker\n"
	@printf "  $(GREEN)make down$(RESET)              Stop and remove Pulsar container + volume\n"
	@printf "  $(GREEN)make install$(RESET)           Install this project in editable mode\n"
	@printf "  $(GREEN)make init$(RESET)              Interactive config wizard\n"
	@printf "  $(GREEN)make doctor$(RESET)            Run environment diagnostics\n"
	@printf "\n$(CYAN)$(BOLD)CLI Demos$(RESET)\n"
	@printf "  $(GREEN)make bootstrap$(RESET)         Create tenant/namespace/topic\n"
	@printf "  $(GREEN)make produce$(RESET)           Send sample JSON messages\n"
	@printf "  $(GREEN)make consume$(RESET)           Read sample JSON messages\n"
	@printf "  $(GREEN)make demo$(RESET)              Run interactive CLI demo\n"
	@printf "  $(GREEN)make demo-auto$(RESET)         Run non-interactive CLI demo\n"
	@printf "\n$(CYAN)$(BOLD)Capstone$(RESET)\n"
	@printf "  $(GREEN)make capstone-experiments$(RESET)  One-click benchmark + scanner + guardrail suite\n"
	@printf "  $(GREEN)make reproduce-paper$(RESET)       Reproduce report artifacts\n"
	@printf "  $(GREEN)make fault-matrix$(RESET)          Execute scripted fault matrix\n"
	@printf "  $(GREEN)make incident-replay$(RESET)       Run flight recorder + replay demo\n"
	@printf "  $(GREEN)make schema-gate$(RESET)           Run schema risk gate\n"
	@printf "  $(YELLOW)make watch$(RESET)                 Live hot-key dashboard (needs session.jsonl)\n"
	@printf "\n$(CYAN)$(BOLD)Dev Tools$(RESET)\n"
	@printf "  $(GREEN)make test$(RESET)              Run test suite\n"
	@printf "  $(GREEN)make lint$(RESET)              Run ruff linter\n"
	@printf "  $(GREEN)make typecheck$(RESET)         Run mypy type checker\n"
	@printf "  $(GREEN)make compile$(RESET)           Compile Python sources\n"
	@printf "  $(GREEN)make docs$(RESET)              Re-generate docs/cli-reference.md\n"

up:
	docker compose up -d
	docker compose up -d

down:
	docker compose down -v
	docker compose down -v

install:
	python -m pip install -e .
	python -m pip install -e .

init:
	pulsar-lab init
	pulsar-lab init

doctor:
	pulsar-lab doctor
	pulsar-lab doctor

showcase:
	PYTHONPATH=src python -m pulsar_lab.cli showcase --host 127.0.0.1 --port 8765

bootstrap:
	pulsar-lab bootstrap --tenant acme --namespace retail --topic orders --partitions 4
	pulsar-lab bootstrap --tenant acme --namespace retail --topic orders --partitions 4

produce:
	pulsar-lab produce --topic persistent://acme/retail/orders --count 20 --interval-ms 100
	pulsar-lab produce --topic persistent://acme/retail/orders --count 20 --interval-ms 100

consume:
	pulsar-lab consume --topic persistent://acme/retail/orders --subscription orders-sub --max-messages 20
	pulsar-lab consume --topic persistent://acme/retail/orders --subscription orders-sub --max-messages 20

demo:
	bash scripts/cli_demo.sh
	bash scripts/cli_demo.sh

demo-auto:
	DEMO_NON_INTERACTIVE=1 bash scripts/cli_demo.sh
	DEMO_NON_INTERACTIVE=1 bash scripts/cli_demo.sh

capstone-experiments:
	bash scripts/run_experiments.sh
	bash scripts/run_experiments.sh

reproduce-paper:
	bash scripts/reproduce_paper_results.sh
	bash scripts/reproduce_paper_results.sh

fault-matrix:
	bash scripts/run_fault_matrix.sh
	bash scripts/run_fault_matrix.sh

incident-replay:
	bash scripts/incident_replay_demo.sh
	bash scripts/incident_replay_demo.sh

schema-gate:
	PYTHONPATH=src python scripts/ci_schema_gate.py \
	  --old-schema schemas/order_event_v1.json \
	  --new-schema schemas/order_event_v2.json \
	  --registry configs/downstream_registry.json
	PYTHONPATH=src python scripts/ci_schema_gate.py \
	  --old-schema schemas/order_event_v1.json \
	  --new-schema schemas/order_event_v2.json \
	  --registry configs/downstream_registry.json

watch:
	pulsar-lab hot-key-watch --record-file artifacts/flight/session.jsonl
	pulsar-lab hot-key-watch --record-file artifacts/flight/session.jsonl

compile:
	python -m compileall src
	python -m compileall src

test:
	python -m pytest tests/ -v
	python -m pytest tests/ -v

lint:
	python -m ruff check src/ tests/ benchmarks/
	python -m ruff check src/ tests/ benchmarks/

typecheck:
	python -m mypy src/
	python -m mypy src/

docs:
	mkdir -p docs
	python scripts/generate_cli_reference.py > docs/cli-reference.md
	@printf "$(GREEN)docs/cli-reference.md regenerated$(RESET)\n"
	mkdir -p docs
	python scripts/generate_cli_reference.py > docs/cli-reference.md
	@printf "$(GREEN)docs/cli-reference.md regenerated$(RESET)\n"
