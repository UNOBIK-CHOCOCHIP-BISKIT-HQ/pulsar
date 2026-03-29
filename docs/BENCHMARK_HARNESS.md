# Benchmark Harness

The benchmark harness is intentionally deterministic and reproducible.

## Run

```bash
python benchmarks/run_experiments.py --profiles benchmarks/profiles.json --output-dir artifacts/results
```

## Outputs

- `benchmark_samples.csv`
- `benchmark_summary.csv`
- `benchmark_summary.md`
- `benchmark_p99_latency.svg`
- `benchmark_mean_throughput.svg`

## Extend

Edit `benchmarks/profiles.json` to add new methods or adjust multipliers.
