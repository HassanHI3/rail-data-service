data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

locals {
  account_id = data.aws_caller_identity.current.account_id
  prefix     = "${var.name}-${var.environment}"
  src_dir    = "${path.root}/../../src"
}
