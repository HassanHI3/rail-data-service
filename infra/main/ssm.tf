# Secrets live in SSM Parameter Store (SecureString). Standard parameters
# are free; Secrets Manager would be $0.40 per secret per month.
#
# Terraform creates them with placeholder values and then ignores changes,
# so the real values are set once by hand and never end up in state or git:
#
#   aws ssm put-parameter --overwrite --type SecureString \
#     --name /rail-data/prod/kafka/username --value '<consumer key>'

locals {
  ssm_prefix = "/${var.name}/${var.environment}"
}

resource "aws_ssm_parameter" "kafka_username" {
  name  = "${local.ssm_prefix}/kafka/username"
  type  = "SecureString"
  value = "change-me"

  lifecycle {
    ignore_changes = [value]
  }
}

resource "aws_ssm_parameter" "kafka_password" {
  name  = "${local.ssm_prefix}/kafka/password"
  type  = "SecureString"
  value = "change-me"

  lifecycle {
    ignore_changes = [value]
  }
}

# Comma separated "name:sha256" pairs, see src/rail_data/authorizer.py
resource "aws_ssm_parameter" "api_keys" {
  name  = "${local.ssm_prefix}/api/keys"
  type  = "SecureString"
  value = "none"

  lifecycle {
    ignore_changes = [value]
  }
}

# JSON: {"bucket": "...", "prefix": "...", "access_key_id": "...",
#        "secret_access_key": "...", "region": "eu-west-2"}
resource "aws_ssm_parameter" "timetable_source" {
  name  = "${local.ssm_prefix}/timetable/source"
  type  = "SecureString"
  value = "none"

  lifecycle {
    ignore_changes = [value]
  }
}
