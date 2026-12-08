variable "region" {
  type    = string
  default = "eu-west-2"
}

variable "environment" {
  type    = string
  default = "prod"
}

variable "name" {
  description = "Prefix for resource names"
  type        = string
  default     = "rail-data"
}

# --- ingestor -------------------------------------------------------------- #

variable "ingestor_image_tag" {
  description = "Tag of the ingestor image in ECR. CI passes the commit SHA."
  type        = string
  default     = "latest"
}

variable "ingestor_enabled" {
  description = "Run the Fargate task. Set false to stop the feed (and the cost) without destroying anything."
  type        = bool
  default     = true
}

variable "ingestor_use_spot" {
  description = "Fargate Spot is ~70% cheaper. Interruptions just mean a short gap while ECS starts a new task."
  type        = bool
  default     = true
}

variable "kafka_bootstrap_servers" {
  description = "From the Rail Data Marketplace subscription page"
  type        = string
  default     = ""
}

variable "kafka_topic" {
  type    = string
  default = "prod-1010-Darwin-Train-Information-Push-Port-IIII2_0-JSON"
}

variable "kafka_group_id" {
  description = "Consumer group id from the Rail Data Marketplace subscription page"
  type        = string
  default     = ""
}

# --- processing / storage --------------------------------------------------- #

variable "station_index_enabled" {
  description = "Write station departure rows to DynamoDB. Roughly doubles DynamoDB writes; turn off if you only need /services."
  type        = bool
  default     = true
}

variable "delay_event_minutes" {
  type    = number
  default = 15
}

variable "latest_state_ttl_days" {
  description = "How long live state stays in DynamoDB. History is kept in S3 regardless."
  type        = number
  default     = 3
}

variable "log_retention_days" {
  type    = number
  default = 14
}

# --- alerts ----------------------------------------------------------------- #

variable "alert_email" {
  description = "Email for CloudWatch alarms. Empty = no email subscription."
  type        = string
  default     = ""
}

variable "no_data_alarm_minutes" {
  description = "Alarm if no batches arrive for this long"
  type        = number
  default     = 15
}

variable "athena_bytes_scanned_cutoff" {
  description = "Per-query scan limit for the Athena workgroup (cost guard)"
  type        = number
  default     = 5368709120 # 5 GB
}
