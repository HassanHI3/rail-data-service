# Custom bus for change events. Anyone who wants to react to cancellations
# or big delays (SOROS, a Slack bot, ...) adds a rule here instead of
# polling the API.
#
# Event shape:
#   source:      rail-data-service
#   detail-type: ServiceCancelled | ServiceDelayed
#   detail:      { rid, uid, ssd, ... }  see src/rail_data/processor.py

resource "aws_cloudwatch_event_bus" "rail" {
  name = "${local.prefix}-events"
}

# Keep a cheap log of events for a couple of weeks so it's easy to see what
# subscribers would receive.
resource "aws_cloudwatch_log_group" "events" {
  name              = "/aws/events/${local.prefix}"
  retention_in_days = var.log_retention_days
}

resource "aws_cloudwatch_event_rule" "log_all" {
  name           = "${local.prefix}-log-all"
  event_bus_name = aws_cloudwatch_event_bus.rail.name
  event_pattern  = jsonencode({ source = ["rail-data-service"] })
}

resource "aws_cloudwatch_event_target" "log_all" {
  rule           = aws_cloudwatch_event_rule.log_all.name
  event_bus_name = aws_cloudwatch_event_bus.rail.name
  arn            = aws_cloudwatch_log_group.events.arn
}

data "aws_iam_policy_document" "events_to_logs" {
  statement {
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.events.arn}:*"]
    principals {
      type        = "Service"
      identifiers = ["events.amazonaws.com", "delivery.logs.amazonaws.com"]
    }
  }
}

resource "aws_cloudwatch_log_resource_policy" "events" {
  policy_name     = "${local.prefix}-events-to-logs"
  policy_document = data.aws_iam_policy_document.events_to_logs.json
}
