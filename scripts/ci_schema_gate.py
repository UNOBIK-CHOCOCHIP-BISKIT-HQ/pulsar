#!/usr/bin/env python3
"""Thin shim: delegates to pulsar_lab.capstone.schema_risk_gate."""
from pulsar_lab.capstone.schema_risk_gate import main

if __name__ == "__main__":
    raise SystemExit(main())

