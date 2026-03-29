# Documentation Index

This folder contains both practical runbooks and theory.

- `getting-started.md`: setup, run, and verify locally.
- `architecture.md`: what each module does and how data flows.
- `cli-demos.md`: copy-paste command demos with expected output style.
- `pulsar_beginners_to_pro.tex`: complete beginner-to-pro Apache Pulsar guide in LaTeX.
- `CAPSTONE_OVERVIEW.md`: capstone scope and subsystem map.
- `DESIGN_DOC.md`: design and tradeoffs of signature subsystems.
- `OPS_RUNBOOK.md`: operations and incident response workflow.
- `FAULT_INJECTION_MATRIX.md`: scripted fault scenarios and expectations.
- `PAPER_REPORT.md`: paper-style report structure.
- `BENCHMARK_HARNESS.md`: reproducible benchmark usage.
- `REPRODUCIBILITY.md`: one-click artifact reproduction guide.
- `SDK_USAGE.md`: importable API usage for subsystem reuse.

Recommended order:

1. `getting-started.md`
2. `cli-demos.md`
3. `architecture.md`
4. `pulsar_beginners_to_pro.tex`
5. `CAPSTONE_OVERVIEW.md`
6. `DESIGN_DOC.md`
7. `PAPER_REPORT.md`

Build the LaTeX guide as PDF:

```bash
cd docs
pdflatex -interaction=nonstopmode -halt-on-error pulsar_beginners_to_pro.tex
```
