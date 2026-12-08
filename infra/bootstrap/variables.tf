variable "region" {
  type    = string
  default = "eu-west-2"
}

variable "github_repo" {
  description = "owner/name of the repo allowed to deploy, e.g. HassanHI3/rail-data-service"
  type        = string
}

variable "budget_limit_gbp" {
  description = "Monthly budget. AWS budgets are in USD, so this is converted roughly."
  type        = number
  default     = 30
}

variable "budget_email" {
  description = "Where budget alerts go"
  type        = string
}

variable "create_github_oidc_provider" {
  description = "Set false if the account already has the GitHub OIDC provider"
  type        = bool
  default     = true
}
