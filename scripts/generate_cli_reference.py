#!/usr/bin/env python
"""Generate docs/cli-reference.md from click --help output.

Run via:
    python scripts/generate_cli_reference.py > docs/cli-reference.md
"""
from __future__ import annotations

import sys
from pathlib import Path

# Make the src tree importable without a full install
sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

import click
from click.testing import CliRunner

from pulsar_lab.cli import cli


def _help_for(cmd_path: list[str]) -> str:
    runner = CliRunner()
    args = cmd_path + ["--help"]
    result = runner.invoke(cli, args, catch_exceptions=False)
    return result.output


def main() -> None:
    lines: list[str] = [
        "# Pulsar Lab — CLI Reference",
        "",
        "> Auto-generated from `pulsar-lab --help`.  "
        "Run `make docs` to regenerate.",
        "",
    ]

    # Top-level help
    lines += ["## Top-level", "", "```", _help_for([]).strip(), "```", ""]

    # Enumerate all commands
    runner = CliRunner()
    ctx = cli.make_context("pulsar-lab", [], resilient_parsing=True)
    for name, cmd in cli.commands.items():  # type: ignore[attr-defined]
        if isinstance(cmd, click.Group):
            lines += [f"## `{name}`", "", "```",
                      _help_for([name]).strip(), "```", ""]
            sub_ctx = cmd.make_context(name, [], parent=ctx, resilient_parsing=True)
            for sub_name, sub_cmd in cmd.commands.items():
                lines += [f"### `{name} {sub_name}`", "", "```",
                           _help_for([name, sub_name]).strip(), "```", ""]
        else:
            lines += [f"## `{name}`", "", "```",
                      _help_for([name]).strip(), "```", ""]

    print("\n".join(lines))


if __name__ == "__main__":
    main()
