# Apache Pulsar End-to-End in Python

This repository provides a practical, runnable Apache Pulsar implementation in Python:

- Pulsar bootstrap/admin setup (`tenant`, `namespace`, partitioned topic)
- Producer and consumer CLI flows
- Typed schema demo (`OrderEvent`) with Pulsar JSON schema
- Local Pulsar runtime with Docker Compose
- Beginner-to-pro documentation, including a deep LaTeX guide
- CLI demo script and sample interaction transcripts

## Quick Start

1. Start Pulsar standalone:

```bash
make up
```

2. Install Python package:

```bash
make install
```

3. Bootstrap tenant/namespace/topic:

```bash
make bootstrap
```

4. Produce and consume messages:

```bash
make produce
make consume
```

5. Run the interactive full demo:

```bash
make demo
```

For non-interactive mode:

```bash
make demo-auto
```

## CLI Entry Point

Use `pulsar-lab --help` to see all commands.

## Docs

See the [`docs/`](docs) directory for:

- Getting started guide
- CLI demos and transcripts
- Architecture/flow explanation
- `pulsar_beginners_to_pro.tex` (beginner-to-advanced deep learning guide)
