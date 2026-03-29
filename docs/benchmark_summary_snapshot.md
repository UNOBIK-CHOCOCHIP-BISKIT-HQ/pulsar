# Benchmark Summary

| Method | p50 Lat (ms) | p95 Lat (ms) | p99 Lat (ms) | Mean Throughput | Mean Backlog | Mean Error | Mean Cost |
|---|---:|---:|---:|---:|---:|---:|---:|
| static_baseline | 81.4129 | 154.0162 | 163.0664 | 2399.3575 | 501.8536 | 0.00849 | 1.1063 |
| manual_tuning | 70.9282 | 133.6584 | 143.0144 | 2770.2294 | 401.176 | 0.00845 | 1.202 |
| naive_autoscaling | 76.3456 | 149.1527 | 154.6617 | 2874.1202 | 405.1606 | 0.008199 | 1.3106 |
| capstone_adaptive | 60.6975 | 116.5992 | 121.2625 | 3216.8973 | 276.1675 | 0.007667 | 1.2433 |
