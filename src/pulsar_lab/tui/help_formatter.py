"""Rich-styled help formatter for click commands."""
from __future__ import annotations

import io
from collections.abc import Sequence

import click
from rich.console import Console
from rich.markup import escape


class RichHelpFormatter(click.HelpFormatter):
    """A click HelpFormatter that emits ANSI-coloured output via Rich."""

    @staticmethod
    def _render(markup: str) -> str:
        buf = io.StringIO()
        Console(file=buf, highlight=False, markup=True).print(markup, end="")
        return buf.getvalue()

    def write_usage(self, prog: str, args: str = "", prefix: str | None = None) -> None:
        prefix = prefix or "Usage: "
        self.write(
            self._render(
                f"[bold cyan]{escape(prefix)}[/]"
                f"[bold white]{escape(prog)} {escape(args)}[/]"
            )
            + "\n"
        )

    def write_heading(self, heading: str) -> None:
        self.write(self._render(f"\n[bold yellow]{escape(heading)}:[/]") + "\n")

    def write_text(self, text: str) -> None:
        buf = io.StringIO()
        Console(file=buf, highlight=False, markup=False).print(f"  {text}", end="")
        self.write(buf.getvalue() + "\n")

    def write_dl(
        self,
        rows: Sequence[tuple[str, str]],
        col_max: int = 30,
        col_spacing: int = 2,
    ) -> None:
        for first, second in rows:
            self.write(
                self._render(
                    f"  [bold green]{escape(first):<{col_max}}[/]"
                    f"[dim]{escape(second)}[/]"
                )
                + "\n"
            )
