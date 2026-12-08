# Grafana Cloud dashboards

Grafana Cloud's free tier is enough for a handful of dashboards.

## Connect AWS

1. In Grafana Cloud, add the **Amazon Athena** data source (and **CloudWatch**
   for the operational panels).
2. Authentication: Grafana Cloud can assume a role in our account. Follow
   the data source's instructions to create a role that trusts Grafana's
   account with the external ID it shows you, and attach the
   `rail-data-prod-grafana-athena` policy Terraform created.
3. Athena settings:
   - Region: `eu-west-2`
   - Catalog: `AwsDataCatalog`
   - Database: `rail_data_prod_rail`
   - Workgroup: `rail-data-prod` (has the 5 GB per-query cap)

Always filter on `dt` in dashboard queries. It's the partition, so it keeps
scans (and cost) small. Use `$__timeFrom()`/`$__timeTo()` to tie it to the
dashboard time range.

## Suggested first dashboard

| Panel | Source | Query |
| --- | --- | --- |
| Messages per hour | Athena | "Messages per hour" in `athena-queries.sql` |
| Cancellations today by operator | Athena | "Cancellations by TOC" |
| Unparsed messages | Athena | `unparsed` column of "Messages per hour" |
| Ingest queue age | CloudWatch | SQS `ApproximateAgeOfOldestMessage`, `rail-data-prod-ingest.fifo` |
| Processor errors | CloudWatch | Lambda `Errors`, `rail-data-prod-processor` |
| Ingestor running | CloudWatch | ECS `CPUUtilization`, service `rail-data-prod-ingestor` |
