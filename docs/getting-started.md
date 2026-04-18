# Getting Started

## 1) Prerequisites

- Docker + Docker Compose
- Python 3.10+
- Internet access to pull container/dependencies

## 2) Start Pulsar

```bash
make up
```

This starts Pulsar standalone and exposes:

- Broker: `pulsar://localhost:6650`
- Admin API: `http://localhost:8080`

## 3) Install Python package

```bash
make install
```

or:

```bash
python -m pip install -e .
```

## 4) Primary demo entrypoint (web showcase)

```bash
make showcase
```

Open:

```text
http://127.0.0.1:8765
```

This guided flow is the default complete capstone path for live demos.

## 5) CLI bootstrap (advanced / fallback)

```bash
pulsar-lab bootstrap --tenant acme --namespace retail --topic orders --partitions 4
```

## 6) Produce and consume (advanced / fallback)

Produce JSON messages:

```bash
pulsar-lab produce \
  --topic persistent://acme/retail/orders \
  --count 10 \
  --interval-ms 50
```

Consume messages:

```bash
pulsar-lab consume \
  --topic persistent://acme/retail/orders \
  --subscription orders-sub \
  --consumer-type shared \
  --initial-position earliest \
  --max-messages 10
```

## 7) Typed schema flow

Bootstrap another topic:

```bash
pulsar-lab bootstrap --tenant acme --namespace retail --topic orders_typed --partitions 2
```

Produce typed `OrderEvent` records:

```bash
pulsar-lab produce-orders --topic persistent://acme/retail/orders_typed --count 5
```

Consume typed records:

```bash
pulsar-lab consume-orders \
  --topic persistent://acme/retail/orders_typed \
  --subscription typed-orders-sub \
  --max-messages 5
```

## 8) Run full scripted CLI demo

```bash
make demo
```

The script writes logs to `logs/cli-demo-<timestamp>.log`.
`make demo` is interactive and pauses before each major step.

For non-interactive mode:

```bash
make demo-auto
```

## 9) Stop local stack

```bash
make down
```

## 10) Capstone one-click suite

```bash
make capstone-experiments
make fault-matrix
make incident-replay
```
