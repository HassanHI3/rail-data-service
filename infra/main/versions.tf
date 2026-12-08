terraform {
  required_version = ">= 1.10"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.7"
    }
  }

  # Filled in at init time: terraform init -backend-config=backend.hcl
  # S3 native locking (use_lockfile) means no DynamoDB lock table to pay for.
  backend "s3" {
    key          = "rail-data-service/main.tfstate"
    region       = "eu-west-2"
    use_lockfile = true
    encrypt      = true
  }
}

provider "aws" {
  region = var.region

  default_tags {
    tags = {
      Project     = "rail-data-service"
      ManagedBy   = "terraform"
      Environment = var.environment
    }
  }
}
