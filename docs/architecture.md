# Architecture and Code Map

## Runtime components

- Pulsar broker in standalone mode (`docker-compose.yml`)
- Python CLI (`src/pulsar_lab/cli.py`)
- Admin layer (`src/pulsar_lab/admin.py`)
- Message producers (`src/pulsar_lab/producer.py`)
- Message consumers (`src/pulsar_lab/consumer.py`)
- Typed event model (`src/pulsar_lab/models.py`)
- Config loader (`src/pulsar_lab/config.py`)
- Adaptive partitioning (`src/pulsar_lab/capstone/adaptive_partitioner.py`)
- Flight recorder/replay (`src/pulsar_lab/capstone/flight_recorder.py`)
- Schema risk scanner (`src/pulsar_lab/capstone/schema_risk.py`)
- SLO guardrail controller (`src/pulsar_lab/capstone/slo_guardrail.py`)

## Data flow

1. `bootstrap` command calls Pulsar Admin REST APIs to ensure tenant/namespace/topic exist.
2. `produce` sends JSON payload bytes with partition keys and properties.
3. `consume` receives messages, decodes JSON payloads, acknowledges each message.
4. `produce-orders` sends typed `OrderEvent` objects via `JsonSchema`.
5. `consume-orders` reads typed records and returns structured output.
6. `capstone-produce` applies adaptive key routing + SLO guardrail decisions and can record timeline events.
7. `flight-replay` replays recorded timeline events.
8. `schema-risk-scan` evaluates schema blast radius against downstream registry.
9. `slo-guardrail-eval` evaluates snapshot decisions (allow/throttle/reject).

## Topic naming

CLI bootstrap takes a short topic name and converts it to a fully qualified topic:

`persistent://<tenant>/<namespace>/<topic>`

Examples:

- `persistent://acme/retail/orders`
- `persistent://acme/retail/orders_typed`

## Subscription modes supported in JSON consumer

- `exclusive`
- `shared`
- `failover`
- `key_shared`

## Configuration

Configuration precedence:

1. Explicit CLI flags
2. Environment variables
3. Config file (`configs/settings.json` if repo-local `configs/` exists, otherwise `~/.pulsar-lab/settings.json`)
4. Built-in defaults

Environment variable defaults:

- `PULSAR_SERVICE_URL=pulsar://localhost:6650`
- `PULSAR_ADMIN_URL=http://localhost:8080`
- `PULSAR_CLUSTER=standalone`

CLI flags override env values.
