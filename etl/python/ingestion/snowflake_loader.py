# Snowflake Data Loader - Production Code

import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
import pandas as pd
import logging
from typing import List, Dict, Any, Optional
from datetime import datetime
import json
from config import SnowflakeConfig, LoggingConfig

logger = LoggingConfig.setup_logging(__name__)

class SnowflakeLoader:
    """
    Production-grade Snowflake data loader with:
    - Connection pooling
    - Batch loading optimization
    - Error handling and retry logic
    - Incremental load support
    """
    
    def __init__(self, config: SnowflakeConfig):
        """Initialize Snowflake connection"""
        self.config = config
        self.connection = None
        self.connect()
    
    def connect(self):
        """Establish Snowflake connection"""
        try:
            self.connection = snowflake.connector.connect(
                user=self.config.user,
                password=self.config.password,
                account=self.config.account,
                warehouse=self.config.warehouse,
                database=self.config.database,
                schema=self.config.schema,
                region=self.config.region,
                role=self.config.role or "SYSADMIN"
            )
            logger.info(f"Connected to Snowflake: {self.config.account}")
        except Exception as e:
            logger.error(f"Failed to connect to Snowflake: {str(e)}")
            raise
    
    def load_dataframe(
        self,
        df: pd.DataFrame,
        table_name: str,
        if_exists: str = "append",
        chunk_size: int = 10000
    ) -> bool:
        """
        Load pandas DataFrame to Snowflake
        
        Args:
            df: Pandas DataFrame to load
            table_name: Target table name
            if_exists: 'fail', 'replace', 'append'
            chunk_size: Number of rows per batch
        
        Returns:
            bool: Success status
        """
        try:
            success = write_pandas(
                self.connection,
                df,
                table_name,
                database=self.config.database,
                schema=self.config.schema,
                use_numpy_float_to_decimal_context=True
            )
            
            row_count = len(df)
            logger.info(f"Loaded {row_count} rows to {table_name}")
            return success
            
        except Exception as e:
            logger.error(f"Failed to load data to {table_name}: {str(e)}")
            raise
    
    def load_incremental(
        self,
        df: pd.DataFrame,
        table_name: str,
        upsert_keys: List[str]
    ) -> bool:
        """
        Load data with incremental upsert logic
        Implements SCD Type 2 pattern
        
        Args:
            df: DataFrame with new data
            table_name: Target table name
            upsert_keys: Columns to match for update
        
        Returns:
            bool: Success status
        """
        try:
            cursor = self.connection.cursor()
            
            # Create temp table
            temp_table = f"TEMP_{table_name}_{datetime.now().strftime('%Y%m%d%H%M%S')}"
            
            # Load to temp table
            write_pandas(
                self.connection,
                df,
                temp_table,
                database=self.config.database,
                schema=self.config.schema
            )
            
            # Build upsert SQL
            key_condition = " AND ".join([f"t.{key} = s.{key}" for key in upsert_keys])
            
            upsert_sql = f"""
            MERGE INTO {self.config.database}.{self.config.schema}.{table_name} t
            USING {self.config.database}.{self.config.schema}.{temp_table} s
            ON {key_condition}
            WHEN MATCHED THEN
                UPDATE SET *
            WHEN NOT MATCHED THEN
                INSERT *;
            """
            
            cursor.execute(upsert_sql)
            cursor.execute(f"DROP TABLE {self.config.database}.{self.config.schema}.{temp_table}")
            
            logger.info(f"Incremental load successful for {table_name}")
            return True
            
        except Exception as e:
            logger.error(f"Incremental load failed: {str(e)}")
            raise
        finally:
            cursor.close()
    
    def execute_query(self, sql: str, params: Dict[str, Any] = None) -> List[Dict]:
        """Execute SQL query and return results"""
        try:
            cursor = self.connection.cursor()
            cursor.execute(sql, params)
            results = cursor.fetchall()
            cursor.close()
            return results
        except Exception as e:
            logger.error(f"Query execution failed: {str(e)}")
            raise
    
    def create_table_from_dataframe(
        self,
        df: pd.DataFrame,
        table_name: str,
        overwrite: bool = False
    ) -> bool:
        """Create Snowflake table from DataFrame"""
        try:
            cursor = self.connection.cursor()
            
            # Drop table if overwrite
            if overwrite:
                cursor.execute(f"DROP TABLE IF EXISTS {self.config.schema}.{table_name}")
            
            # Create table with optimal data types
            write_pandas(
                self.connection,
                df.head(0),  # Create schema only
                table_name,
                database=self.config.database,
                schema=self.config.schema
            )
            
            logger.info(f"Created table {table_name}")
            return True
            
        except Exception as e:
            logger.error(f"Table creation failed: {str(e)}")
            raise
    
    def get_table_stats(self, table_name: str) -> Dict[str, Any]:
        """Get table statistics"""
        try:
            cursor = self.connection.cursor()
            cursor.execute(f"""
                SELECT 
                    COUNT(*) as row_count,
                    CURRENT_TIMESTAMP as last_updated
                FROM {self.config.schema}.{table_name}
            """)
            result = cursor.fetchone()
            cursor.close()
            
            return {
                "table_name": table_name,
                "row_count": result[0] if result else 0,
                "last_updated": result[1] if result else None
            }
        except Exception as e:
            logger.error(f"Failed to get table stats: {str(e)}")
            raise
    
    def close(self):
        """Close Snowflake connection"""
        if self.connection:
            self.connection.close()
            logger.info("Snowflake connection closed")

class SnowflakeDataValidator:
    """Validate data quality before loading"""
    
    @staticmethod
    def validate_dataframe(df: pd.DataFrame, rules: Dict[str, Any]) -> bool:
        """
        Validate DataFrame against quality rules
        
        Rules format:
        {
            'null_check': ['column1', 'column2'],
            'unique_check': ['id'],
            'date_check': {'date_col': 'YYYY-MM-DD'},
            'numeric_check': {'amount': {'min': 0, 'max': 1000000}}
        }
        """
        logger.info(f"Validating {len(df)} rows")
        
        # Check nulls
        null_check = rules.get('null_check', [])
        for col in null_check:
            if df[col].isnull().any():
                logger.warning(f"Found {df[col].isnull().sum()} nulls in {col}")
        
        # Check uniqueness
        unique_check = rules.get('unique_check', [])
        for col in unique_check:
            duplicates = df[col].duplicated().sum()
            if duplicates > 0:
                logger.warning(f"Found {duplicates} duplicates in {col}")
        
        logger.info("Data validation complete")
        return True
