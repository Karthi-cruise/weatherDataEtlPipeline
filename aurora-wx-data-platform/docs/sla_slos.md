# SLAs & SLOs

## Target SLAs

| Metric | SLA | Measurement |
|--------|-----|-------------|
| Ingestion latency | P99 < 5 sec | Event timestamp to Kafka committed |
| Data freshness | < 2 min | Event time to queryable in curated |
| Availability | 99.99% | API + pipeline uptime |
| Data accuracy | > 99.5% | Validation pass rate |
| API P99 latency | < 200 ms | Request to response |

## SLO Error Budget

- 99.99% availability → 4.38 min downtime/month
- 99.5% accuracy → 0.5% of events may fail validation

## Alerts

See [monitoring/alerts/pipeline_alerts.yaml](../monitoring/alerts/pipeline_alerts.yaml).
