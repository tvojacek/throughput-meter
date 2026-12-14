# Analytics

`cli stats` / `GET /analytics` over the `reporting` views, for a time window and optionally one target:

* throughput per target and direction: count, failure rate, avg / median / p95 / min / max sustained Mbit/s
* latency per target: avg / median / p95 of the run medians, average jitter
* runs per target: succeeded / partial / failed / interrupted and failure rate
* trend: avg and median Mbit/s per time bucket
* best and worst runs per target and direction

Example (`docker compose run --rm cli stats -since 1h`, shortened; one run on loopback in docker):

```json
{
  "throughput": [
    {"target": "target-1", "direction": "download", "subtests": 1, "succeeded": 1, "failure_rate": 0,
     "avg_mbps": 13931.3, "median_mbps": 13931.3, "p95_mbps": 13931.3, "min_mbps": 13931.3, "max_mbps": 13931.3},
    {"target": "target-1", "direction": "upload", "subtests": 1, "succeeded": 1, "failure_rate": 0,
     "avg_mbps": 7906.3, "median_mbps": 7906.3, "p95_mbps": 7906.3, "min_mbps": 7906.3, "max_mbps": 7906.3}
  ],
  "latency": [{"target": "target-1", "subtests": 1, "succeeded": 1, "avg_median_ms": 0.18, "median_median_ms": 0.18, "p95_median_ms": 0.18, "avg_jitter_ms": 0.08}],
  "runs": [{"target": "target-1", "runs": 1, "succeeded": 1, "partial": 0, "failed": 0, "interrupted": 0, "failure_rate": 0}],
  "trend": [{"bucket": "2026-12-11T00:00:00Z", "target": "target-1", "direction": "download", "succeeded": 1, "avg_mbps": 13931.3, "median_mbps": 13931.3}],
  "best_worst": [{"rank": "best", "target": "target-1", "direction": "download", "run_id": 1, "sustained_mbps": 13931.3}]
}
```

Grafana reads the same views.

## Grafana dashboards

<http://127.0.0.1:3000> (anonymous read-only view, or log in as `viewer` or `admin`, see [Passwords](operations.md#passwords)); the home page is the Overview.
Three dashboards in the folder **Speed test** are provisioned from `grafana/dashboards/*.json` (provider `grafana/dashboards.yaml`).
They are read-only in the UI for everyone: change the JSON and Grafana reloads it within 30 s.
All queries use only the `reporting` views; the time range is Grafana's, filters are the variables `$target`, `$client` (and `$direction` on Performance).
Speeds are sustained Mbit/s of succeeded subtests.

| Dashboard | Panels |
|---|---|
| Overview | runs, failure rate, median download / upload / latency, running + queued; runs by status over time (stacked bars); latest runs table (status coloured, speeds, latency, duration, error) |
| Performance | throughput per run; median and p5 per time bucket (p5 = slow tail); latency per run (median, jitter); latency median and p95; speed histogram; targets compared by median and p5; target ranking table (best first) |
| Reliability | failure rate by target and by subtest over time; failed subtests (error, received / sent / unreceived bytes, peer IP, target cert hash); subtest duration; warm-up duration; unreceived bytes |

Failed, partial and interrupted runs are shown as annotations (toggle *Failed / partial runs*; *All runs* is off by default).
