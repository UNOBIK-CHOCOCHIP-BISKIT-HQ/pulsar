# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [Unreleased]

### Added

#### UI/UX Expansion Suite

- **`rich` runtime dependency** (`>=13.7`) for all terminal rendering.
- **Global `--output` flag** (`pretty` / `json` / `quiet`): defaults to `pretty`
  when stdout is a TTY, `json` otherwise — existing scripts piping JSON are
  unaffected.
- **Per-command rich renderers** (`src/pulsar_lab/tui/renderers.py`):
  - `bootstrap` → green `Panel` with topic path and partitions.
  - `produce` / `produce-orders` → `Table` with Seq #, Message ID, Key, Payload.
  - `consume` / `consume-orders` / `consume-multi` → same table style with
    Received-at column.
  - `capstone-produce` → two-panel layout: metrics summary + hot-key bar chart.
  - `slo-guardrail-eval` → colour-coded action column (green/yellow/red) with
    per-metric SLO ratio bars.
  - `schema-risk-scan` → change-set diff table (green added / red removed /
    yellow type-changed) + downstream blast-radius table sorted by risk score.
  - `flight-replay` → indented event tree with emoji-prefixed event-type icons.
  - `read` / `consume-dlt` → table renderers.
  - `status` → `rich.Tree` cluster/tenant/topic health tree.
  - `doctor` → structured check table with ✔/⚠/✗ icons.
- **Color-coded error/warn/success helpers**: `_error()` (red ✗), `_warn()`
  (yellow ⚠), `_success()` (green ✔) via `rich.print` to stderr.
- **Startup banner** printed when `--output pretty` and stdout is a TTY.
- **`pulsar-lab status`** — broker health, cluster list, tenant list, optional
  topic list and stats; exits 1 if health check fails.
- **`pulsar-lab doctor`** — 8-point environment diagnostic: Python version,
  package versions, env vars, Docker, broker TCP, Admin API.
- **`pulsar-lab init`** — interactive setup wizard writing `configs/settings.json`
  (or `~/.pulsar-lab/settings.json`); `--force` to overwrite.
- **`pulsar-lab config` subgroup**:
  - `config show` — pretty table of current settings.
  - `config set KEY=VALUE` — update one key.
  - `config reset [--yes]` — restore defaults.
- **`flight-replay --interactive`** — step-through mode: each event in a
  syntax-highlighted `Panel`; `n` next / `a` auto / `q` quit.
- **`--example` flag** on every command — prints a copy-pasteable shell example
  using `rich.Syntax` with Monokai theme.
- **`--dry-run` flag** on `produce`, `produce-orders`, `capstone-produce` —
  generates payloads without opening a broker connection.
- **`pulsar-lab completion <bash|zsh|fish>`** — emit shell completion script via
  click's built-in machinery.
- **`RichHelpFormatter`** (`src/pulsar_lab/tui/help_formatter.py`) — styled
  `--help` output with bold headings, coloured option names.
- **Enhanced `hot-key-watch` dashboard** (`dashboard.py`):
  - Replaced raw ANSI clear loop with `rich.Live` + `rich.Layout`.
  - Three panels: Hot-Key Ratios (with sparkline column), SLO Decision
    Distribution, Session Timeline (last 5 events with emoji icons).
  - `--tail N` flag — seed from last N lines; subsequent reads are incremental.
  - `--filter-stream` flag — focus on a single event stream.
- **`benchmarks/run_experiments.py`** — rich `Progress` bar while simulating;
  rich `Table` summary printed when stdout is a TTY; artifacts unchanged.
- **`make doctor`**, **`make init`**, **`make watch`**, **`make docs`** targets.
- **Makefile** — ANSI coloured help output, targets grouped visually.
- **`scripts/generate_cli_reference.py`** — auto-generates `docs/cli-reference.md`
  from click `--help` output; wired to `make docs`.
- **`CHANGELOG.md`** (this file) wired to `[project.urls]` in `pyproject.toml`.

### Changed

- All `click.echo(f"... failed: ...", err=True)` calls replaced by `render_error()`.
- `cli.py` command handlers now use `_render(ctx, command, data)` dispatcher
  instead of `_print_json`.
- `dashboard.py` fully rewritten to use `rich.Live` / `rich.Layout` / `rich.Table`.
- `benchmarks/run_experiments.py` enhanced with rich output (non-breaking).

---

## [0.1.0] — Initial release

### Added

- Pulsar bootstrap/admin setup (tenant, namespace, partitioned topic).
- Producer and consumer CLI flows with typed `OrderEvent` schema.
- Capstone subsystems: adaptive partitioner, flight recorder/replay,
  schema risk scanner, SLO guardrail (threshold + PID).
- Local Pulsar runtime with Docker Compose.
- Benchmark simulation suite with CSV/SVG/Markdown outputs.
- 34-test pytest suite.
- `mypy` and `ruff` static analysis.
