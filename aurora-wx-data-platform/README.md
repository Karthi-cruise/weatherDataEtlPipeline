# AURORA-WX

**Autonomous Unified Real-time Observability & Resilient Analytics for Weather**

[![CI](https://github.com/your-org/aurora-wx/actions/workflows/test.yml/badge.svg)](https://github.com/your-org/aurora-wx/actions)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

---

## Problem Statement

Build a **highly available, real-time weather data ingestion and analytics platform** capable of handling petabyte-scale multi-source data, supporting real-time alerts, historical analytics, ML forecasting, and external API monetization—with strict SLAs and global scalability.

## Scale & Metrics

| Metric | Target |
|--------|--------|
| **Throughput** | 1M+ events/min |
| **Ingestion Latency** | < 5 sec |
| **Data Freshness** | < 2 min |
| **Availability** | 99.99% |
| **Data Accuracy** | > 99.5% |

## Architecture Overview

```
┌─────────────────┐     ┌──────────────────┐     ┌─────────────────┐
│  Data Sources   │     │  Ingestion       │     │  Stream Proc    │
│  NOAA • OWM     │────▶│  Kafka/Kinesis   │────▶│  Spark/Flink    │
│  IoT • Radar    │     │  Schema Registry │     │  Watermarking   │
└─────────────────┘     └──────────────────┘     └────────┬────────┘
                                                          │
┌─────────────────┐     ┌──────────────────┐     ┌────────▼────────┐
│  APIs & ML      │     │  Data Lake       │     │  Validation     │
│  REST • GraphQL │◀────│  S3 + Iceberg    │◀────│  Great Expect   │
│  Tiered Access  │     │  Raw→Curated     │     │  Quarantine     │
└─────────────────┘     └──────────────────┘     └─────────────────┘
```

📖 **Full architecture** → [ARCHITECTURE.md](ARCHITECTURE.md)

## Quick Start

```bash
# Clone & setup
git clone https://github.com/your-org/aurora-wx.git && cd aurora-wx
cp .env.example .env   # Edit with your API keys
make install

# Run local infra (Kafka, Zookeeper, Schema Registry)
make infra-up

# Ingest sample data
make ingest-sample

# Start API server
make api-run
```

## Project Structure

```
aurora-wx-data-platform/
├── ingestion/          # Kafka, Kinesis, MQTT producers & consumers
├── stream_processing/  # Spark Streaming, Flink jobs
├── batch_processing/   # Daily aggregations, geo-enrichment
├── data_quality/       # Great Expectations, validation, quarantine
├── data_lake/          # Raw → Cleaned → Enriched → Curated zones
├── governance/         # Glue catalog, lineage, PII masking
├── orchestration/      # Airflow DAGs
├── ml/                 # Feature store, models, drift detection
├── api/                # REST API, auth, rate limiting
├── monitoring/         # Prometheus, Grafana, alerts
├── infra/              # Terraform, CloudFormation
└── tests/              # Unit, integration, load tests
```

## Tech Stack

| Layer | Technologies |
|-------|-------------|
| Ingestion | Apache Kafka, AWS Kinesis, MQTT |
| Processing | Apache Spark, Apache Flink |
| Storage | S3, Apache Iceberg, Parquet |
| Analytics | Athena, Redshift |
| ML | SageMaker, Feast |
| Orchestration | Apache Airflow |

## License

Apache 2.0 — see [LICENSE](LICENSE)
