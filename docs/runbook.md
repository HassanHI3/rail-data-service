# Runbook

All names assume the `prod` environment.

## Alarms

### `rail-data-prod-no-data`
No batches reached SQS for 15 minutes.

1. Is the task running?
   `aws ecs describe-services --cluster rail-data-prod --services rail-data-prod-ingestor --query 'services[0].{running:runningCount,desired:desiredCount,events:events[:5]}'`
2. Check its logs: CloudWatch → `/ecs/rail-data-prod-ingestor`.
   - `SASL authentication error`: the RDM credentials are wrong or expired.
     Update the SSM parameters and force a new deployment (README step 4).
   - Repeated starts and stops: probably Spot capacity. Wait, or set
     `ingestor_use_spot = false` and deploy.
3. Check the Open Rail Data group for a Darwin outage.

### `rail-data-prod-dlq-not-empty`
A batch failed processing five times.

1. Look at the processor logs (`/aws/lambda/rail-data-prod-processor`) around
   the alarm time for the stack trace.
2. Fix and deploy.
3. Redrive: SQS console → `rail-data-prod-ingest-dlq.fifo` → *Start DLQ redrive*.

The raw messages are also in S3 (`history/`, `parsed = false`), so nothing is
lost even if you purge the DLQ.

### `rail-data-prod-backlog`
Processing is more than 10 minutes behind. Usually follows processor errors
(FIFO stops on a failure to keep order). Check the processor logs first.

### `rail-data-prod-timetable-failed`
Daily timetable job failed. Logs: `/aws/lambda/rail-data-prod-timetable`.
Re-run it by hand:
`aws lambda invoke --function-name rail-data-prod-timetable /dev/stdout`

### `rail-data-prod-api-5xx`
API Lambda errors. Logs: `/aws/lambda/rail-data-prod-api`.

## Common tasks

**Restart the ingestor**
`aws ecs update-service --cluster rail-data-prod --service rail-data-prod-ingestor --force-new-deployment`

**Replay from Kafka**
The ingestor commits offsets only after SQS accepts a batch, so after an
outage it carries on from where it stopped, as long as Kafka still holds the
messages. To go further back, reset the consumer group's offsets (Kafka CLI
or RDM support). Processing is idempotent, so replaying is safe.

**Rebuild DynamoDB from history**
Everything in DynamoDB can be rebuilt from `s3://<archive>/history/`. Read the
`payload` column for the days you need and feed it through
`rail_data.processor.process_batch` (via `pack_batch`).

**Add or revoke an API key**
Edit `/rail-data/prod/api/keys` (README step 5). Changes take up to 5 minutes
because of authorizer caching.

**Look at raw messages**
Athena, workgroup `rail-data-prod`, see `docs/athena-queries.sql`.
