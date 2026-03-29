#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json

from pulsar_lab.capstone.schema_risk import scan_schema_risk


def main() -> int:
    parser = argparse.ArgumentParser(description="CI schema risk gate")
    parser.add_argument("--old-schema", required=True)
    parser.add_argument("--new-schema", required=True)
    parser.add_argument("--registry", required=True)
    parser.add_argument("--max-score", type=int, default=20)
    args = parser.parse_args()

    report = scan_schema_risk(
        old_schema_path=args.old_schema,
        new_schema_path=args.new_schema,
        registry_path=args.registry,
    )

    payload = report.to_dict()
    print(json.dumps(payload, indent=2, sort_keys=True))

    if report.summary_risk_score > args.max_score:
        print(
            f"Schema risk gate failed: score {report.summary_risk_score} exceeds threshold {args.max_score}"
        )
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
