# Documentation Index

This folder contains both practical runbooks and theory.

- `getting-started.md`: setup, run, and verify locally.
- `architecture.md`: what each module does and how data flows.
- `cli-demos.md`: copy-paste command demos with expected output style.
- `TA_SHOWCASE_RUNBOOK.md`: end-to-end live demo script and talking points.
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
3. `TA_SHOWCASE_RUNBOOK.md`
4. `architecture.md`
5. `pulsar_beginners_to_pro.tex`
6. `CAPSTONE_OVERVIEW.md`
7. `DESIGN_DOC.md`
8. `PAPER_REPORT.md`

Build the LaTeX guide as PDF:

```bash
cd docs
pdflatex -interaction=nonstopmode -halt-on-error pulsar_beginners_to_pro.tex
```
