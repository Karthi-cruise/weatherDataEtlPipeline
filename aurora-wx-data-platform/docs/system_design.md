# AURORA-WX System Design

## Overview

See [ARCHITECTURE.md](../ARCHITECTURE.md) for the main architecture document.

## Key Design Decisions

### Why Kafka + Kinesis?
- **Kafka**: Primary for on-prem/hybrid; exactly-once semantics; schema registry.
- **Kinesis**: AWS-native backup; serverless Lambda triggers; lower ops overhead.

### Why Watermarking?
Late-arriving events (e.g., satellite data delayed) would corrupt windowed aggregates. Watermarking allows a grace period (10 min) before closing windows.

### Why Geo-Hash Partitioning?
Weather queries are often geo-scoped. Partitioning by geo-hash minimizes scan size for regional dashboards.

### Why Quarantine vs. Drop?
Bad records are quarantined for investigation and potential repair. Dropping loses forensic value and can hide systematic sensor failures.
