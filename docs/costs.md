# Costs

Rough monthly figures for eu-west-2 at Darwin's normal volume. These are
estimates to check against Cost Explorer after the first week, not quotes.

| Item | Why it's cheap | Rough cost |
| --- | --- | --- |
| Ingestor (Fargate Spot, ARM, 0.25 vCPU / 0.5 GB) | Spot ~70% off, Graviton ~20% off | £2–4 |
| Public IPv4 for the ingestor | Instead of a NAT gateway (~£30+) | ~£3 |
| SQS FIFO | Messages are batched and gzipped, so thousands of requests a day rather than millions | ~£0 (free tier) |
| Processor Lambda (ARM) | Few invocations thanks to batching | ~£0–1 |
| DynamoDB on-demand | Updates merged per train per batch; items expire via TTL | **£5–30**, the main variable |
| Firehose → S3 | Lines packed into ~900 KB records (Firehose bills per 5 KB) | £1–2 |
| S3 history | Gzipped, then IA after 30 days, Glacier IR after 90 | ~£1, growing slowly |
| API Gateway HTTP API + authorizer | Authorizer result cached 5 min | ~£0 at low traffic |
| CloudWatch | 14-day log retention, 6 alarms (10 free) | ~£1 |
| SSM Parameter Store | Standard parameters are free (Secrets Manager isn't) | £0 |
| Athena | Per-query 5 GB scan cap on the workgroup | pennies per query |

**Expected total: roughly £15–40/month**, mostly DynamoDB writes.

## Levers if it's higher than expected

1. **Turn off the station index** (`station_index_enabled = false`). Roughly
   halves DynamoDB writes; you lose `/v1/stations/.../departures` but keep
   `/v1/services/{rid}` and all history.
2. **Bigger batches**: raise `BATCH_MAX_SECONDS` on the ingestor. More updates
   to the same train get merged into one write. Live data gets a few seconds
   staler.
3. **Pause the feed**: `ingestor_enabled = false`. Everything else costs close
   to nothing when idle.
4. **Fall back to on-demand Fargate** only if Spot interruptions become a
   problem (`ingestor_use_spot = false`, roughly 3x the compute cost).

## Things deliberately left out

- NAT gateway, load balancer, Secrets Manager, DynamoDB PITR, Container
  Insights, Glue crawlers, Firehose dynamic partitioning. Each costs real
  money for something we don't need yet.
