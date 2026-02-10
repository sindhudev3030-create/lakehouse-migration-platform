# Snowflake Infrastructure Configuration

resource "snowflake_database" "analytics" {
  name            = "ANALYTICS_DB_${upper(var.environment)}"
  comment         = "Main analytics database for lakehouse ${var.environment}"
  data_retention_time_in_days = var.data_retention_days

  tags = {
    Environment = var.environment
    Layer       = "analytics"
  }
}

resource "snowflake_schema" "raw" {
  name     = "RAW_LAYER"
  database = snowflake_database.analytics.name
  comment  = "Raw data ingestion layer"
}

resource "snowflake_schema" "staging" {
  name     = "STAGING_LAYER"
  database = snowflake_database.analytics.name
  comment  = "Staging transformations"
}

resource "snowflake_schema" "marts" {
  name     = "DATA_MARTS"
  database = snowflake_database.analytics.name
  comment  = "Business-ready analytics tables"
}

resource "snowflake_schema" "governance" {
  name     = "GOVERNANCE"
  database = snowflake_database.analytics.name
  comment  = "Data lineage and governance tables"
}

# Snowflake Warehouse for ETL
resource "snowflake_warehouse" "etl" {
  name           = "ETL_WH_${upper(var.environment)}"
  warehouse_size = var.environment == "prod" ? "LARGE" : "SMALL"
  auto_suspend   = 5
  auto_resume    = true

  tags = {
    Purpose = "etl"
  }
}

# Snowflake Warehouse for Analytics
resource "snowflake_warehouse" "analytics" {
  name           = "ANALYTICS_WH_${upper(var.environment)}"
  warehouse_size = var.environment == "prod" ? "XLARGE" : "MEDIUM"
  auto_suspend   = 10
  auto_resume    = true

  tags = {
    Purpose = "analytics"
  }
}

# Data Lake Service Role
resource "snowflake_role" "data_engineer" {
  name = "DATA_ENGINEER_ROLE_${upper(var.environment)}"

  comment = "Role for data engineers"
}

resource "snowflake_role" "analyst" {
  name = "ANALYST_ROLE_${upper(var.environment)}"
  comment = "Role for data analysts"
}

# Grant permissions
resource "snowflake_database_grant" "data_engineer" {
  database_name = snowflake_database.analytics.name
  privilege     = "USAGE"
  roles         = [snowflake_role.data_engineer.name]
  with_grant_option = false
}

# Snowflake Integration with S3
resource "snowflake_storage_integration" "s3_integration" {
  name            = "S3_INTEGRATION_${upper(var.environment)}"
  type            = "EXTERNAL_STAGE"
  storage_provider = "S3"
  enabled         = true
  s3_bucket_arn   = "arn:aws:s3:::${var.s3_bucket_name}"
  storage_aws_role_arn = aws_iam_role.snowflake_role.arn

  comment = "Integration for S3 data lake"
}

# Snowflake Stage for Raw Data
resource "snowflake_stage" "raw_data" {
  name     = "RAW_STAGE"
  database = snowflake_database.analytics.name
  schema   = snowflake_schema.raw.name
  url      = "s3://${var.s3_bucket_name}/raw/"
  storage_integration = snowflake_storage_integration.s3_integration.name

  file_format = "TYPE='PARQUET' COMPRESSION='SNAPPY'"
}

# IAM Role for Snowflake
resource "aws_iam_role" "snowflake_role" {
  name = "snowflake-s3-access-${var.environment}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Principal = {
          AWS = "arn:aws:iam::YOUR_AWS_ACCOUNT:root"
        }
        Action = "sts:AssumeRole"
        Condition = {
          StringEquals = {
            "sts:ExternalId" = snowflake_storage_integration.s3_integration.s3_external_id
          }
        }
      }
    ]
  })
}

resource "aws_iam_role_policy" "snowflake_s3_policy" {
  name   = "snowflake-s3-policy-${var.environment}"
  role   = aws_iam_role.snowflake_role.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:ListBucket",
          "s3:GetBucketVersioning"
        ]
        Resource = [
          "arn:aws:s3:::${var.s3_bucket_name}/*",
          "arn:aws:s3:::${var.s3_bucket_name}"
        ]
      }
    ]
  })
}

# Outputs
output "snowflake_database_name" {
  value       = snowflake_database.analytics.name
  description = "Snowflake database name"
}

output "snowflake_warehouse_etl" {
  value       = snowflake_warehouse.etl.name
  description = "Snowflake ETL warehouse name"
}

output "snowflake_warehouse_analytics" {
  value       = snowflake_warehouse.analytics.name
  description = "Snowflake analytics warehouse name"
}
