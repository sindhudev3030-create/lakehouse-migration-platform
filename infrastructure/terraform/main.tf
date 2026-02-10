terraform {
  required_version = ">= 1.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 3.0"
    }
    snowflake = {
      source  = "Snowflake-Labs/snowflake"
      version = "~> 0.63"
    }
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.30"
    }
  }

  backend "s3" {
    bucket         = "your-terraform-state-bucket"
    key            = "lakehouse-migration/terraform.tfstate"
    region         = "us-east-1"
    encrypt        = true
    dynamodb_table = "terraform-state-lock"
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Environment = var.environment
      Project     = "lakehouse-migration"
      ManagedBy   = "Terraform"
      CreatedAt   = timestamp()
    }
  }
}

provider "azurerm" {
  features {}
  subscription_id = var.azure_subscription_id
  tenant_id       = var.azure_tenant_id
}

provider "snowflake" {
  region       = var.snowflake_region
  account      = var.snowflake_account
  user         = var.snowflake_user
  password     = var.snowflake_password
  authenticator = var.snowflake_authenticator
}

provider "databricks" {
  host  = var.databricks_host
  token = var.databricks_token
}

## Local variables
locals {
  project_name = "lakehouse-migration"
  common_tags = {
    Project     = local.project_name
    Environment = var.environment
    CreatedBy   = "Terraform"
    ManagedBy   = "DataEngineering"
  }
}

## Data sources
data "aws_caller_identity" "current" {}
data "aws_availability_zones" "available" {
  state = "available"
}

## Outputs
output "snowflake_database" {
  description = "Snowflake database name"
  value       = module.snowflake.database_name
  sensitive   = false
}

output "databricks_workspace_url" {
  description = "Databricks workspace URL"
  value       = module.databricks.workspace_url
  sensitive   = false
}

output "s3_data_bucket" {
  description = "S3 bucket for raw data"
  value       = module.aws.s3_bucket_name
  sensitive   = false
}

output "azure_adls_endpoint" {
  description = "Azure ADLS Gen2 endpoint"
  value       = module.azure.adls_primary_blob_endpoint
  sensitive   = false
}
