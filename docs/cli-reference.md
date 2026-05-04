# Pulsar Lab — CLI Reference

> Auto-generated from `pulsar-lab --help`.  Run `make docs` to regenerate.

## Top-level

```
Usage: pulsar-lab [OPTIONS] COMMAND [ARGS]...

  End-to-end Apache Pulsar demo CLI in Python.

Options:
  --log-level [DEBUG|INFO|WARNING|ERROR]
                                  Set logging level
  -o, --output [pretty|json|quiet]
                                  Output format (default: pretty when TTY, json
                                  otherwise)
  --help                          Show this message and exit.

Commands:
  bootstrap                  Create tenant/namespace/partitioned topic.
  capstone-produce           Produce with adaptive partitioning + SLO...
  clean                      Clear all backlog and subscriptions from a topic.
  completion                 Generate shell completion script.
  config                     Manage pulsar-lab configuration.
  consume                    Consume JSON messages.
  consume-dlt                Consume with Dead Letter Topic support.
  consume-multi              Consume from multiple topics.
  consume-orders             Consume typed OrderEvent messages.
  dlq-inspect                Safely peek at failed messages in a Dead...
  doctor                     Run environment diagnostics.
  durable-subscription-demo  Demonstrate durable subscription resume across...
  fan-out-demo               Demonstrate pub-sub fan-out by running...
  fault-tolerance-demo       Validate durable subscription resume across a...
  flight-replay              Replay timeline from flight recorder.
  hot-key-watch              Live hot-key dashboard from flight recorder file.
  init                       Interactive setup wizard — write...
  load-balance-demo          Demonstrate load distribution across competing...
  persistence-demo           Produce → restart broker → consume; validates...
  produce                    Produce JSON messages.
  produce-orders             Produce typed OrderEvent messages.
  read                       Read messages using the Reader API.
  retention-get              Get retention policy for a namespace.
  retention-set              Set retention policy for a namespace.
  schema-risk-scan           Predict schema blast radius.
  showcase                   Launch lightweight web UI for the full...
  slo-guardrail-eval         Evaluate SLO guardrail decisions.
  status                     Check broker health, clusters, and tenants.
  verify-ordering            Verify monotonic ordering per partition using...
```

## `bootstrap`

```
Usage: pulsar-lab bootstrap [OPTIONS]

  Create tenant/namespace/partitioned topic.

Options:
  --admin-url TEXT      [default: ($PULSAR_ADMIN_URL)]
  --cluster TEXT        [default: ($PULSAR_CLUSTER)]
  --tenant TEXT         [required]
  --namespace TEXT      [required]
  --topic TEXT          Topic short name, e.g. orders  [required]
  --partitions INTEGER
  --example             Print a usage example and exit
  --help                Show this message and exit.
```

## `clean`

```
Usage: pulsar-lab clean [OPTIONS]

  Clear all backlog and subscriptions from a topic.

Options:
  --admin-url TEXT
  --cluster TEXT
  --tenant TEXT     [required]
  --namespace TEXT  [required]
  --topic TEXT      Topic short name, e.g. orders  [required]
  --help            Show this message and exit.
```

## `retention-get`

```
Usage: pulsar-lab retention-get [OPTIONS]

  Get retention policy for a namespace.

Options:
  --admin-url TEXT
  --tenant TEXT     [required]
  --namespace TEXT  [required]
  --example         Print a usage example and exit
  --help            Show this message and exit.
```

## `retention-set`

```
Usage: pulsar-lab retention-set [OPTIONS]

  Set retention policy for a namespace.

Options:
  --admin-url TEXT
  --tenant TEXT           [required]
  --namespace TEXT        [required]
  --time-minutes INTEGER  Retention time in minutes (-1 means unlimited, 0
                          disables)  [required]
  --size-mb INTEGER       Retention size in MB (-1 means unlimited, 0 disables)
                          [required]
  --example               Print a usage example and exit
  --help                  Show this message and exit.
```

## `produce`

```
Usage: pulsar-lab produce [OPTIONS]

  Produce JSON messages.

Options:
  --service-url TEXT
  --topic TEXT                    [required]
  --count INTEGER
  --interval-ms INTEGER
  --key-space INTEGER
  --compression [none|lz4|zlib|zstd|snappy]
  --no-batching
  --async                         Use async send
  --dry-run                       Generate payloads without sending
  --example                       Print a usage example and exit
  --help                          Show this message and exit.
```

## `consume`

```
Usage: pulsar-lab consume [OPTIONS]

  Consume JSON messages.

Options:
  --service-url TEXT
  --topic TEXT                    [required]
  --subscription TEXT             [required]
  --consumer-name TEXT
  --consumer-type [exclusive|shared|failover|key_shared]
  --initial-position [latest|earliest]
  --max-messages INTEGER
  --timeout-ms INTEGER
  --retry                         Enable retry topic
  --example                       Print a usage example and exit
  --help                          Show this message and exit.
```

## `produce-orders`

```
Usage: pulsar-lab produce-orders [OPTIONS]

  Produce typed OrderEvent messages.

Options:
  --service-url TEXT
  --topic TEXT           [required]
  --count INTEGER
  --interval-ms INTEGER
  --dry-run              Generate payloads without sending
  --example              Print a usage example and exit
  --help                 Show this message and exit.
```

## `consume-orders`

```
Usage: pulsar-lab consume-orders [OPTIONS]

  Consume typed OrderEvent messages.

Options:
  --service-url TEXT
  --topic TEXT            [required]
  --subscription TEXT     [required]
  --consumer-name TEXT
  --max-messages INTEGER
  --timeout-ms INTEGER
  --example               Print a usage example and exit
  --help                  Show this message and exit.
```

## `capstone-produce`

```
Usage: pulsar-lab capstone-produce [OPTIONS]

  Produce with adaptive partitioning + SLO guardrail + flight recording.

Options:
  --service-url TEXT
  --topic TEXT                    [required]
  --count INTEGER
  --interval-ms INTEGER
  --key-space INTEGER
  --compression [none|lz4|zlib|zstd|snappy]
  --no-batching
  --adaptive-window-size INTEGER
  --adaptive-min-messages INTEGER
  --adaptive-hot-threshold FLOAT
  --adaptive-max-shards INTEGER
  --guardrail-max-p99-latency-ms FLOAT
  --guardrail-max-backlog INTEGER
  --guardrail-max-error-rate FLOAT
  --guardrail-soft-limit-ratio FLOAT
  --guardrail-type [threshold|pid]
  --snapshot-file TEXT
  --record-file TEXT
  --async                         Use async send
  --dry-run                       Generate payloads without sending
  --example                       Print a usage example and exit
  --help                          Show this message and exit.
```

## `flight-replay`

```
Usage: pulsar-lab flight-replay [OPTIONS]

  Replay timeline from flight recorder.

Options:
  --record-file TEXT    [required]
  --speed FLOAT
  --max-events INTEGER
  --interactive         Step through events one at a time
  --example             Print a usage example and exit
  --help                Show this message and exit.
```

## `schema-risk-scan`

```
Usage: pulsar-lab schema-risk-scan [OPTIONS]

  Predict schema blast radius.

Options:
  --old-schema TEXT        [required]
  --new-schema TEXT        [required]
  --registry TEXT          [required]
  --output-json TEXT
  --output-markdown TEXT
  --registry-version TEXT  Filter consumers by schema version
  --example                Print a usage example and exit
  --help                   Show this message and exit.
```

## `slo-guardrail-eval`

```
Usage: pulsar-lab slo-guardrail-eval [OPTIONS]

  Evaluate SLO guardrail decisions.

Options:
  --snapshot-file TEXT        [required]
  --max-p99-latency-ms FLOAT
  --max-backlog INTEGER
  --max-error-rate FLOAT
  --soft-limit-ratio FLOAT
  --example                   Print a usage example and exit
  --help                      Show this message and exit.
```

## `consume-dlt`

```
Usage: pulsar-lab consume-dlt [OPTIONS]

  Consume with Dead Letter Topic support.

Options:
  --service-url TEXT
  --topic TEXT                   [required]
  --subscription TEXT            [required]
  --consumer-name TEXT
  --max-messages INTEGER
  --timeout-ms INTEGER
  --dlt-topic TEXT
  --max-redeliver-count INTEGER
  --example                      Print a usage example and exit
  --help                         Show this message and exit.
```

## `consume-multi`

```
Usage: pulsar-lab consume-multi [OPTIONS]

  Consume from multiple topics.

Options:
  --service-url TEXT
  --topics TEXT                   Topics to consume from  [required]
  --subscription TEXT             [required]
  --consumer-name TEXT
  --consumer-type [exclusive|shared|failover|key_shared]
  --max-messages INTEGER
  --timeout-ms INTEGER
  --example                       Print a usage example and exit
  --help                          Show this message and exit.
```

## `dlq-inspect`

```
Usage: pulsar-lab dlq-inspect [OPTIONS]

  Safely peek at failed messages in a Dead Letter Topic.

Options:
  --service-url TEXT
  --topic TEXT            Base topic or DLT topic name  [required]
  --max-messages INTEGER
  --timeout-ms INTEGER
  --help                  Show this message and exit.
```

## `read`

```
Usage: pulsar-lab read [OPTIONS]

  Read messages using the Reader API.

Options:
  --service-url TEXT
  --topic TEXT             [required]
  --start-message-id TEXT  earliest|latest or ledger:entry:partition[:batch] or
                           base64 serialized MessageId
  --max-messages INTEGER
  --timeout-ms INTEGER
  --example                Print a usage example and exit
  --help                   Show this message and exit.
```

## `verify-ordering`

```
Usage: pulsar-lab verify-ordering [OPTIONS]

  Verify monotonic ordering per partition using a sequence field in the JSON
  payload.

Options:
  --service-url TEXT
  --topic TEXT                    [required]
  --subscription TEXT             [required]
  --consumer-name TEXT
  --consumer-type [exclusive|shared|failover|key_shared]
  --initial-position [latest|earliest]
  --max-messages INTEGER
  --timeout-ms INTEGER
  --sequence-field TEXT           JSON field used to check ordering
  --example                       Print a usage example and exit
  --help                          Show this message and exit.
```

## `fan-out-demo`

```
Usage: pulsar-lab fan-out-demo [OPTIONS]

  Demonstrate pub-sub fan-out by running multiple consumers with unique
  subscriptions.

Options:
  --service-url TEXT
  --topic TEXT                [required]
  --consumers INTEGER
  --messages INTEGER
  --timeout-ms INTEGER
  --subscription-prefix TEXT
  --example                   Print a usage example and exit
  --help                      Show this message and exit.
```

## `durable-subscription-demo`

```
Usage: pulsar-lab durable-subscription-demo [OPTIONS]

  Demonstrate durable subscription resume across consumer restarts.

Options:
  --service-url TEXT
  --topic TEXT             [required]
  --subscription TEXT      If omitted, a unique subscription is generated
  --first-batch INTEGER
  --first-consume INTEGER
  --second-batch INTEGER
  --timeout-ms INTEGER
  --example                Print a usage example and exit
  --help                   Show this message and exit.
```

## `load-balance-demo`

```
Usage: pulsar-lab load-balance-demo [OPTIONS]

  Demonstrate load distribution across competing consumers (shared
  subscription).

Options:
  --service-url TEXT
  --topic TEXT                  [required]
  --consumers INTEGER
  --messages INTEGER
  --timeout-ms INTEGER
  --overall-timeout-ms INTEGER
  --subscription-prefix TEXT
  --example                     Print a usage example and exit
  --help                        Show this message and exit.
```

## `persistence-demo`

```
Usage: pulsar-lab persistence-demo [OPTIONS]

  Produce → restart broker → consume; validates message persistence across
  restart.

Options:
  --service-url TEXT
  --admin-url TEXT
  --cluster TEXT
  --tenant TEXT                   [default: acme]
  --namespace TEXT                [default: retail]
  --count INTEGER
  --timeout-ms INTEGER
  --container TEXT                [default: pulsar-standalone]
  --topic-prefix TEXT             [default: persistence-demo]
  --health-timeout-seconds FLOAT
  --restart-sleep-seconds FLOAT
  --example                       Print a usage example and exit
  --help                          Show this message and exit.
```

## `fault-tolerance-demo`

```
Usage: pulsar-lab fault-tolerance-demo [OPTIONS]

  Validate durable subscription resume across a broker restart.

Options:
  --service-url TEXT
  --admin-url TEXT
  --cluster TEXT
  --tenant TEXT                   [default: acme]
  --namespace TEXT                [default: retail]
  --first-batch INTEGER
  --first-consume INTEGER
  --second-batch INTEGER
  --timeout-ms INTEGER
  --container TEXT                [default: pulsar-standalone]
  --topic-prefix TEXT             [default: fault-tolerance-demo]
  --health-timeout-seconds FLOAT
  --restart-sleep-seconds FLOAT
  --example                       Print a usage example and exit
  --help                          Show this message and exit.
```

## `hot-key-watch`

```
Usage: pulsar-lab hot-key-watch [OPTIONS]

  Live hot-key dashboard from flight recorder file.

Options:
  --record-file TEXT        [required]
  --refresh-interval FLOAT
  --max-iterations INTEGER
  --tail INTEGER            Seed from last N lines only
  --filter-stream TEXT      Only show a specific event stream
  --example                 Print a usage example and exit
  --help                    Show this message and exit.
```

## `status`

```
Usage: pulsar-lab status [OPTIONS]

  Check broker health, clusters, and tenants.

Options:
  --admin-url TEXT
  --namespace TEXT  List topics for this namespace (tenant/ns)
  --topic TEXT      Fetch stats for this topic
  --example         Print a usage example and exit
  --help            Show this message and exit.
```

## `doctor`

```
Usage: pulsar-lab doctor [OPTIONS]

  Run environment diagnostics.

Options:
  --example  Print a usage example and exit
  --help     Show this message and exit.
```

## `showcase`

```
Usage: pulsar-lab showcase [OPTIONS]

  Launch lightweight web UI for the full capstone showcase flow.

Options:
  --host TEXT                     [default: 127.0.0.1]
  --port INTEGER                  [default: 8765]
  --tenant TEXT                   [default: acme]
  --namespace TEXT                [default: retail]
  --topic TEXT                    [default: orders]
  --session-root TEXT             [default: artifacts/showcase]
  --open-browser / --no-open-browser
                                  [default: no-open-browser]
  --dry-run                       Print resolved showcase config and exit
  --example                       Print a usage example and exit
  --help                          Show this message and exit.
```

## `init`

```
Usage: pulsar-lab init [OPTIONS]

  Interactive setup wizard — write configs/settings.json.

Options:
  --force  Overwrite existing config
  --help   Show this message and exit.
```

## `config`

```
Usage: pulsar-lab config [OPTIONS] COMMAND [ARGS]...

  Manage pulsar-lab configuration.

Options:
  --help  Show this message and exit.

Commands:
  reset  Reset config to defaults.
  set    Set a config key.
  show   Show current configuration.
```

### `config show`

```
Usage: pulsar-lab config show [OPTIONS]

  Show current configuration.

Options:
  --help  Show this message and exit.
```

### `config set`

```
Usage: pulsar-lab config set [OPTIONS] ASSIGNMENT

  Set a config key.  Usage: pulsar-lab config set service_url=pulsar://...

Options:
  --help  Show this message and exit.
```

### `config reset`

```
Usage: pulsar-lab config reset [OPTIONS]

  Reset config to defaults.

Options:
  --yes
  --help  Show this message and exit.
```

## `completion`

```
Usage: pulsar-lab completion [OPTIONS] {bash|zsh|fish}

  Generate shell completion script.

  Usage:     eval $(pulsar-lab completion bash)     pulsar-lab completion zsh >
  ~/.zsh/completions/_pulsar-lab

Options:
  --help  Show this message and exit.
```

