# Documentation Index

This folder contains both practical runbooks and theory.

- `getting-started.md`: setup, run, and verify locally.
- `architecture.md`: what each module does and how data flows.
- `cli-demos.md`: copy-paste command demos with expected output style.
- `pulsar_beginners_to_pro.tex`: complete beginner-to-pro Apache Pulsar guide in LaTeX.

Recommended order:

1. `getting-started.md`
2. `cli-demos.md`
3. `architecture.md`
4. `pulsar_beginners_to_pro.tex`

Build the LaTeX guide as PDF:

```bash
cd docs
pdflatex -interaction=nonstopmode -halt-on-error pulsar_beginners_to_pro.tex
```
