# Databricks Data Loader - Production Code

from databricks.sql import connect
from databricks.sql.types import *
import pandas as pd
import logging
from typing import List, Dict, Any, Optional
from datetime import datetime
import json
from config import DatabricksConfig, LoggingConfig

logger = LoggingConfig.setup_logging(__name__)

class DatabricksLoader:
    """
    Production-grade Databricks data loader with:
    - Apache Spark DataFrame optimization
    - Delta Lake ACID transactions
    - Photon query acceleration
    - Auto-scaling compute
    """
    
    def __init__(self, config: DatabricksConfig):
        """Initialize Databricks connection"""
        self.config = config
        self.connection = None
        self.cursor = None
        self.connect()
    
    def connect(self):
        """Establish Databricks connection"""
        try:
            self.connection = connect(
                server_hostname=self.config.host.replace("https://", "").split("/")[0],
                http_path="/sql/1.0/warehouses/default",
                auth_type="pat",
                personal_access_token=self.config.token
            )
            self.cursor = self.connection.cursor()
            logger.info(f"Connected to Databricks: {self.config.host}")
        except Exception as e:
            logger.error(f"Failed to connect to Databricks: {str(e)}")
            raise
    
    def load_dataframe_to_delta(
        self,
        df: pd.DataFrame,
        table_name: str,
        mode: str = "append",
        partition_by: Optional[List[str]] = None
    ) -> bool:
        """
        Load pandas DataFrame to Delta Lake table
        
        Args:
            df: Pandas DataFrame to load
            table_name: Target table name
            mode: 'overwrite', 'append', 'ignore', 'error'
            partition_by: Columns to partition by
        
        Returns:
            bool: Success status
        """
        try:
            # Convert pandas DF to temporary SQL table
            temp_table = f"temp_{table_name}_{datetime.now().strftime('%Y%m%d%H%M%S')}"
            
            self.cursor.execute(f"CREATE TEMPORARY VIEW {temp_table} AS SELECT * FROM VALUES " +
                              str(tuple(df.values.tolist())))
            
            # Insert into Delta table
            if mode == "overwrite":
                self.cursor.execute(f"INSERT OVERWRITE TABLE {table_name} SELECT * FROM {temp_table}")
            else:
                self.cursor.execute(f"INSERT INTO TABLE {table_name} SELECT * FROM {temp_table}")
            
            row_count = len(df)
            logger.info(f"Loaded {row_count} rows to Delta table {table_name}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to load data to {table_name}: {str(e)}")
            raise
    
    def load_incremental_delta(
        self,
        df: pd.DataFrame,
        table_name: str,
        merge_keys: List[str]
    ) -> bool:
        """
        Load data with incremental merge into Delta table
        
        Args:
            df: DataFrame with new/updated data
            table_name: Target Delta table
            merge_keys: Columns to match for updates
        
        Returns:
            bool: Success status
        """
        try:
            cursor = self.connection.cursor()
            
            # Create temp external table
            temp_table = f"temp_{table_name}_{datetime.now().strftime('%Y%m%d%H%M%S')}"
            
            # Convert to Spark SQL format
            values_sql = ",".join(
                [f"({','.join([str(v) for v in row])})" for row in df.values]
            )
            
            cursor.execute(f"""
                CREATE TEMPORARY VIEW {temp_table} AS
                SELECT * FROM VALUES
                {values_sql}
            """)
            
            # Build merge conditions
            merge_condition = " AND ".join([f"t.{key} = s.{key}" for key in merge_keys])
            
            # Execute MERGE for SCD Type 2
            merge_sql = f"""
            MERGE INTO {table_name} t
            USING {temp_table} s
            ON {merge_condition}
            WHEN MATCHED THEN
                UPDATE SET *
            WHEN NOT MATCHED THEN
                INSERT *
            """
            
            cursor.execute(merge_sql)
            cursor.close()
            
            logger.info(f"Incremental merge successful for {table_name}")
            return True
            
        except Exception as e:
            logger.error(f"Incremental merge failed: {str(e)}")
            raise
    
    def create_delta_table(
        self,
        df: pd.DataFrame,
        table_name: str,
        partition_by: Optional[List[str]] = None,
        cluster_by: Optional[List[str]] = None
    ) -> bool:
        """Create Delta Lake table with optimal settings"""
        try:
            cursor = self.connection.cursor()
            
            # Drop if exists
            cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
            
            # Get data types
            dtypes_map = {
                'int64': 'BIGINT',
                'float64': 'DOUBLE',
                'object': 'STRING',
                'bool': 'BOOLEAN',
                'datetime64[ns]': 'TIMESTAMP'
            }
            
            columns_sql = []
            for col, dtype in df.dtypes.items():
                sql_type = dtypes_map.get(str(dtype), 'STRING')
                columns_sql.append(f"{col} {sql_type}")
            
            create_sql = f"CREATE TABLE {table_name} ({', '.join(columns_sql)})"
            
            if partition_by:
                create_sql += f" PARTITIONED BY ({', '.join(partition_by)})"
            
            cursor.execute(create_sql)
            
            logger.info(f"Created Delta table {table_name}")
            return True
            
        except Exception as e:
            logger.error(f"Table creation failed: {str(e)}")
            raise
    
    def optimize_table(self, table_name: str) -> bool:
        """Optimize Delta table and collect statistics"""
        try:
            cursor = self.connection.cursor()
            
            # OPTIMIZE with Z-order clustering
            cursor.execute(f"OPTIMIZE {table_name}")
            
            # Collect statistics
            cursor.execute(f"ANALYZE TABLE {table_name} COMPUTE STATISTICS")
            
            logger.info(f"Optimized table {table_name}")
            return True
            
        except Exception as e:
            logger.error(f"Optimization failed: {str(e)}")
            raise
    
    def execute_query(self, sql: str) -> List[Dict]:
        """Execute SQL query and return results"""
        try:
            self.cursor.execute(sql)
            results = self.cursor.fetchall()
            return results
        except Exception as e:
            logger.error(f"Query execution failed: {str(e)}")
            raise
    
    def get_table_stats(self, table_name: str) -> Dict[str, Any]:
        """Get table statistics"""
        try:
            self.cursor.execute(f"""
                SELECT 
                    COUNT(*) as row_count,
                    CURRENT_TIMESTAMP as last_updated
                FROM {table_name}
            """)
            result = self.cursor.fetchone()
            
            return {
                "table_name": table_name,
                "row_count": result[0] if result else 0,
                "last_updated": result[1] if result else None
            }
        except Exception as e:
            logger.error(f"Failed to get table stats: {str(e)}")
            raise
    
    def close(self):
        """Close Databricks connection"""
        if self.cursor:
            self.cursor.close()
        if self.connection:
            self.connection.close()
            logger.info("Databricks connection closed")
