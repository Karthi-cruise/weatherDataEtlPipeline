# AURORA-WX System Architecture

## 1. High-Level Design

### 1.1 Pipeline Flow

```
Data Sources (NOAA, OWM, IoT, Radar)
           │
           ▼
┌──────────────────────────────────────────────────────────────┐
│  INGESTION LAYER                                              │
│  • Kafka (primary) • Kinesis (backup) • MQTT bridge           │
│  • Schema Registry (Avro) • Exactly-once semantics            │
│  • Dynamic throttling • Source trust scoring                  │
└──────────────────────────────────────────────────────────────┘
           │
           ▼
┌──────────────────────────────────────────────────────────────┐
│  VALIDATION & QUALITY                                         │
│  • Great Expectations • Range/cross-sensor/temporal checks    │
│  • Geo-spatial validation • Self-healing (auto-quarantine)    │
└──────────────────────────────────────────────────────────────┘
           │
           ▼
┌──────────────────────────────────────────────────────────────┐
│  PROCESSING LAYER                                             │
│  • Stream: Spark/Flink (windowing, watermarking)              │
│  • Batch: Spark (incremental, geo-hash partitioning)          │
│  • Hybrid Lambda + Kappa architecture                         │
└──────────────────────────────────────────────────────────────┘
           │
           ▼
┌──────────────────────────────────────────────────────────────┐
│  DATA LAKE (S3 + Iceberg)                                     │
│  Raw → Cleaned → Enriched → Curated                           │
│  • Time-travel • Cold→Hot tiering • Auto-expiration           │
└──────────────────────────────────────────────────────────────┘
           │
           ├──────────────────┬──────────────────┬─────────────┐
           ▼                  ▼                  ▼             ▼
    ┌──────────┐       ┌──────────┐       ┌──────────┐  ┌──────────┐
    │ Analytics│       │ ML Layer │       │ APIs     │  │Governance│
    │ Redshift │       │ Feast    │       │ REST/GQL │  │ Atlas    │
    │ Athena   │       │ SageMaker│       │ Tiered   │  │ Glue     │
    └──────────┘       └──────────┘       └──────────┘  └──────────┘
```

### 1.2 Data Sources

| Source | Type | Frequency | Trust Score |
|--------|------|-----------|-------------|
| NOAA / IMD APIs | REST | 5–10 min | High |
| OpenWeatherMap | REST | 1 min | High |
| Satellite (NetCDF) | Files | Hourly | High |
| Weather Radar | Streaming | Near-real-time | Medium |
| IoT Stations | MQTT | 1–5 min | Variable |
| Airport Sensors | REST | 1 min | High |
| Crowd-sourced | Mobile | Variable | Low |

---

## 2. Ingestion Layer

### 2.1 Kafka Topology

```
Topic: raw.weather.events
  ├── Partitions: 24 (keyed by geo_hash)
  ├── Retention: 7 days
  └── Replication: 3

Topic: dlq.weather.events
  └── Failed events for manual review
```

### 2.2 Schema Evolution

- **Avro** for event payloads (compact, schema evolution)
- **Schema Registry** for versioning
- Backward compatibility enforced on all changes

### 2.3 Innovations

1. **Dynamic throttling**: If consumer lag > 10k messages, producers back off.
2. **Source trust scoring**: Unreliable sensors deprioritized in partitioning.

---

## 3. Validation & Quality

### 3.1 Validation Rules

| Check | Example |
|-------|---------|
| Range | temp ∈ [-50, 60]°C |
| Cross-sensor | Neighboring stations within 5°C |
| Temporal | No sudden 20°C jump in 1 min |
| Geo-spatial | lat ∈ [-90, 90], lon ∈ [-180, 180] |

### 3.2 Self-Healing

```
Sensor drift detected → Auto-flag → Auto-exclude → Notify Ops
```

---

## 4. Failure Scenarios & Mitigations

| Scenario | Mitigation |
|----------|------------|
| Kafka broker failure | Auto-failover, replication factor 3 |
| Bad sensor spike | Quarantine to DLQ, alert |
| Region outage | Cross-region replay from S3 |
| Schema breaking change | Backward compatibility enforced |
| Downstream lag | Producer throttling |

---

## 5. SLAs & SLOs

| Metric | SLA | Measurement |
|--------|-----|-------------|
| Ingestion latency | < 5 sec | P99 |
| Data freshness | < 2 min | Event time to queryable |
| Availability | 99.99% | Uptime |
| Data accuracy | > 99.5% | Validation pass rate |

---

## 6. Security

- IAM-based access
- Encryption at rest (S3 SSE, KMS)
- Encryption in transit (TLS 1.3)
- Secrets Manager for API keys
- PII auto-masking for public APIs
