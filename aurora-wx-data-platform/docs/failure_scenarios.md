# Failure Scenarios & Mitigations

| Scenario | Detection | Mitigation |
|----------|-----------|------------|
| Kafka broker down | Health check fails | Auto-failover; replication factor 3 |
| Bad sensor spike | Validation fails | Quarantine; alert ops; auto-exclude sensor |
| Region outage | Cross-region health | Failover to standby; replay from S3 |
| Schema breaking change | Registry validation | Enforce backward compatibility; version topics |
| Consumer lag > SLA | Lag metric | Throttle producers; scale consumers |
| DLQ overflow | DLQ size metric | Alert; increase retention; manual review |

## Runbooks

1. **Pipeline lag**: Scale Spark/Flink workers; check for slow S3 writes.
2. **Validation rate drop**: Check new source; review quarantine; update rules.
3. **API 5xx**: Check RDS/Redis; scale API replicas.
