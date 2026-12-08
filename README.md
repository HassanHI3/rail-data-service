# rail-data-service

Standalone service that takes the live Darwin feed from the
[Rail Data Marketplace](https://raildata.org.uk), keeps every message in S3 for
history, and serves the latest train running state through a small API.

It's deliberately separate from SOROS. Nothing here depends on SOROS; if SOROS
(or anything else) wants the data it calls the API or subscribes to the events.

Built to be cheap: no NAT gateway, Fargate Spot on ARM, batched messages,
pay-per-request everything. See [docs/costs.md](docs/costs.md).

## How it works

```
Rail Data Marketplace (Darwin Kafka)
        │
        ▼
Fargate Spot ingestor ──► SQS FIFO (+ DLQ) ──► processor Lambda
                                                   │
                         ┌─────────────────────────┼──────────────────────┐
                         ▼                         ▼                      ▼
                 DynamoDB (latest)        Firehose ──► S3 (history)   EventBridge
                         │                         │                (cancellations,
                         ▼                         ▼                 big delays)
                 API Gateway (v1)          Glue + Athena ──► Grafana Cloud
                         │
                         ▼
                 SOROS / other clients

Daily: EventBridge Scheduler ──► timetable Lambda ──► S3 + CRS lookup in DynamoDB
```

| Part | Where |
| --- | --- |
| Kafka consumer, batches + gzips messages into SQS | `src/rail_data/ingestor.py`, `ingestor/Dockerfile` |
| Darwin parsing (JSON and XML topics) | `src/rail_data/darwin.py` |
| Processor: history, latest state, events | `src/rail_data/processor.py` |
| API + API key check | `src/rail_data/api.py`, `src/rail_data/authorizer.py`, `openapi/v1.yaml` |
| Daily timetable + reference data | `src/rail_data/timetable.py` |
| Infrastructure | `infra/bootstrap` (one-off), `infra/main` (everything else) |

## Local development

```bash
python -m venv .venv && source .venv/bin/activate
make install
make test     # pytest
make lint     # ruff
```

The tests use fake AWS clients, so no AWS account is needed.

## First deploy

You need: an AWS account with admin access on your machine, Terraform 1.10+,
and subscriptions on the Rail Data Marketplace to **Darwin Real Time Train
Information** (Kafka) and **Darwin Timetable**.

### 1. Bootstrap (once, from your laptop)

Creates the Terraform state bucket, the GitHub OIDC roles and a budget alert.

```bash
cd infra/bootstrap
cp terraform.tfvars.example terraform.tfvars   # fill in your email
terraform init
terraform apply
```

Note the three outputs. The bootstrap state stays local in
`infra/bootstrap/terraform.tfstate`; keep it somewhere safe (it's gitignored).

In **AWS Billing → Cost allocation tags**, activate the `Project` tag so the
budget only counts this project.

### 2. GitHub repo variables

**Settings → Secrets and variables → Actions → Variables**:

| Variable | Value |
| --- | --- |
| `AWS_PLAN_ROLE_ARN` | `plan_role_arn` output |
| `AWS_DEPLOY_ROLE_ARN` | `deploy_role_arn` output |
| `TF_STATE_BUCKET` | `state_bucket` output |
| `KAFKA_BOOTSTRAP_SERVERS` | from the RDM subscription page |
| `KAFKA_GROUP_ID` | from the RDM subscription page |
| `ALERT_EMAIL` | where alarms go |

None of these are secret. The Kafka username and password go into SSM, not
GitHub (step 4).

### 3. Deploy

**Actions → deploy → Run workflow** on `main`. It builds the ingestor image,
pushes it to ECR, runs `terraform plan` and applies it. Untick *apply* to only
see the plan.

Confirm the SNS email subscription that arrives afterwards, or you won't get
alarms.

### 4. Set the secrets (once)

Terraform creates the parameters with placeholder values and never touches
the values again, so real secrets never end up in state or git.

```bash
aws ssm put-parameter --overwrite --type SecureString \
  --name /rail-data/prod/kafka/username --value '<RDM consumer key>'
aws ssm put-parameter --overwrite --type SecureString \
  --name /rail-data/prod/kafka/password --value '<RDM consumer secret>'

# restart the ingestor so it picks them up
aws ecs update-service --cluster rail-data-prod --service rail-data-prod-ingestor --force-new-deployment
```

Timetable access (from the Darwin Timetable subscription):

```bash
aws ssm put-parameter --overwrite --type SecureString \
  --name /rail-data/prod/timetable/source \
  --value '{"bucket":"<bucket>","prefix":"<prefix>","access_key_id":"<key>","secret_access_key":"<secret>","region":"eu-west-2"}'
```

### 5. Give someone an API key

```bash
python -c "import hashlib,secrets; k=secrets.token_urlsafe(32); print('key:', k); print('hash:', hashlib.sha256(k.encode()).hexdigest())"
aws ssm put-parameter --overwrite --type SecureString \
  --name /rail-data/prod/api/keys --value 'soros:<hash>'
```

Send them the key, keep only the hash. Several clients: `soros:<hash>,grafana:<hash>`.

```bash
curl -H "x-api-key: <key>" "$(terraform -chdir=infra/main output -raw api_url)/v1/stations/KGX/departures"
```

## Day to day

- Pull requests run tests, `terraform fmt`/`validate`, and post a
  `terraform plan` comment (once the AWS variables are set).
- Merging doesn't deploy. Run the **deploy** workflow when you want changes
  live.
- Pause the feed (and most of the cost) without deleting anything: set
  `ingestor_enabled = false` and deploy.

More: [runbook](docs/runbook.md) · [costs](docs/costs.md) ·
[Grafana](docs/grafana.md) · [Athena queries](docs/athena-queries.sql)

## Using the data from SOROS

Three options, from least to most coupled:

1. **Events**: add an EventBridge rule on the `rail-data-prod-events` bus for
   `ServiceCancelled` / `ServiceDelayed`.
2. **API**: call `/v1/...` with an API key. Generate a client from
   `openapi/v1.yaml`, e.g.
   `npx @openapitools/openapi-generator-cli generate -i openapi/v1.yaml -g python -o clients/python --package-name rail_data_api_client`.
3. **History**: query Athena (`rail_data_prod_rail` database).

## Known gaps

- The Darwin JSON format isn't formally documented. The parser handles both
  the JSON and XML topics and keeps every raw message in S3 regardless, so if
  something is parsed wrong the history can be reprocessed.
- One consumer group per RDM subscription, so a second (dev) environment
  needs its own subscription.
