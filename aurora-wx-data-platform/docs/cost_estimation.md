# Cost Estimation (AWS)

## Monthly Estimates (us-east-1)

| Component | Config | Est. $/mo |
|-----------|--------|-----------|
| MSK (Kafka) | 3 brokers, kafka.t3.small | ~$450 |
| S3 | 10 TB, Standard + IA | ~$250 |
| EMR (Spark) | 1 master + 3 workers, m5.xlarge | ~$700 |
| Glue | Crawler + 100 DPU-hr | ~$50 |
| Athena | 1 TB scanned | ~$5 |
| API (ECS/Fargate) | 2 tasks | ~$70 |
| **Total** | | **~$1,525** |

## Scaling

- 10x throughput: ~3x Kafka, ~5x EMR → ~$4k/mo
- Cold tier (S3 Glacier): 50% savings for 6+ month data
