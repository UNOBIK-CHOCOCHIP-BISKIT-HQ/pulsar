.PHONY: help up down install bootstrap produce consume demo demo-auto compile

help:
	@echo "Targets:"
	@echo "  make up         - Start Pulsar standalone in Docker"
	@echo "  make down       - Stop and remove Pulsar container + volume"
	@echo "  make install    - Install this project in editable mode"
	@echo "  make bootstrap  - Create tenant/namespace/topic"
	@echo "  make produce    - Send sample JSON messages"
	@echo "  make consume    - Read sample JSON messages"
	@echo "  make demo       - Run interactive CLI demo"
	@echo "  make demo-auto  - Run non-interactive CLI demo"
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

compile:
	python -m compileall src
