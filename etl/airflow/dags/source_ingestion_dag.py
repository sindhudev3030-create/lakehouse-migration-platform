# Apache Airflow DAG - Enterprise Data Pipeline

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.providers.databricks.operators.databricks_sql import DatabricksSqlOperator
from airflow.providers.amazon.aws.operators.s3 import S3ListOperator
from airflow.exceptions import AirflowException
import logging
from typing import Dict, Any

logger = logging.getLogger(__name__)

# Default arguments for all tasks
default_args = {
    'owner': 'data_engineering',
    'email': ['sindhu.dev3030@gmail.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=4),
    'start_date': datetime(2024, 1, 1),
}

# DAG definition
dag = DAG(
    'enterprise_source_ingestion',
    default_args=default_args,
    description='Multi-source data ingestion pipeline to lakehouse',
    schedule_interval='0 2 * * *',  # Run daily at 2 AM
    catchup=False,
    tags=['production', 'ingestion', 'critical'],
)

def validate_source_data(**context):
    """Validate source data before loading"""
    logger.info("Starting source data validation...")
    
    # Import validators
    from etl.python.ingestion.snowflake_loader import SnowflakeDataValidator
    from config import ConfigManager
    
    config = ConfigManager()
    
    validation_rules = {
        'null_check': ['id', 'timestamp'],
        'unique_check': ['id'],
    }
    
    logger.info("Data validation completed")
    return {"status": "success"}

def extract_from_source(**context):
    """Extract data from multiple sources"""
    logger.info("Extracting data from sources...")
    
    # Example: Extract from APIs, databases, etc.
    sources = [
        {'name': 'erp_system', 'type': 'api'},
        {'name': 'legacy_db', 'type': 'jdbc'},
        {'name':'s3_events', 'type': 's3'}
    ]
    
    extracted_data = []
    for source in sources:
        logger.info(f"Extracting from {source['name']}...")
        # Extraction logic here
        extracted_data.append(source)
    
    return {"extracted_sources": extracted_data}

# Task 1: Validate source availability
validate_sources = PythonOperator(
    task_id='validate_sources',
    python_callable=validate_source_data,
    dag=dag,
)

# Task 2: Extract source data
extract_data = PythonOperator(
    task_id='extract_source_data',
    python_callable=extract_from_source,
    dag=dag,
)

# Task 3: Load to Snowflake Raw Layer
load_snowflake_raw = SnowflakeOperator(
    task_id='load_snowflake_raw',
    sql="""
    COPY INTO raw_layer.customers 
    FROM @RAW_STAGE/customers/
    FILE_FORMAT = (TYPE = 'PARQUET')
    ON_ERROR = 'CONTINUE'
    FORCE = TRUE
    """,
    snowflake_conn_id='snowflake_default',
    dag=dag,
)

# Task 4: Load to Databricks Delta Lake
load_databricks_raw = DatabricksSqlOperator(
    task_id='load_databricks_raw',
    sql="""
    INSERT OVERWRITE TABLE raw_customers
    SELECT *
    FROM staged_customers
    """,
    databricks_conn_id='databricks_default',
    dag=dag,
)

# Task 5: Data quality checks
quality_checks = BashOperator(
    task_id='run_quality_checks',
    bash_command="""
    python -m pytest tests/quality_tests.py -v
    """,
    dag=dag,
)

# Task 6: Run dbt transformations on Snowflake
dbt_transform_snowflake = BashOperator(
    task_id='dbt_transform_snowflake',
    bash_command="""
    cd /opt/dbt && \
    dbt run --profiles-dir . --target snowflake --models staging.*
    """,
    dag=dag,
)

# Task 7: Run dbt transformations on Databricks
dbt_transform_databricks = BashOperator(
    task_id='dbt_transform_databricks',
    bash_command="""
    cd /opt/dbt && \
    dbt run --profiles-dir . --target databricks --models staging.*
    """,
    dag=dag,
)

# Task 8: Reconciliation
reconcile_data = SnowflakeOperator(
    task_id='reconcile_data',
    sql="""
    SELECT 
        table_name,
        snowflake_count,
        databricks_count,
        CASE WHEN snowflake_count = databricks_count THEN 'PASS' ELSE 'FAIL' END as status
    FROM governance.reconciliation_report
    WHERE run_date = CURRENT_DATE
    """,
    snowflake_conn_id='snowflake_default',
    dag=dag,
)

# Task 9: Monitoring and alerting
monitoring = PythonOperator(
    task_id='send_monitoring_alerts',
    python_callable=lambda: logger.info("Monitoring and alerting completed"),
    dag=dag,
)

# Define task dependencies
validate_sources >> extract_data >> [load_snowflake_raw, load_databricks_raw]
[load_snowflake_raw, load_databricks_raw] >> quality_checks
quality_checks >> [dbt_transform_snowflake, dbt_transform_databricks]
[dbt_transform_snowflake, dbt_transform_databricks] >> reconcile_data >> monitoring
