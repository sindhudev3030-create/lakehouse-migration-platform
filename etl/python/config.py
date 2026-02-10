# Python Configuration and Utilities

import os
import yaml
import json
from typing import Dict, Any, Optional
from dataclasses import dataclass
from dotenv import load_dotenv
import logging

load_dotenv()

@dataclass
class DatabaseConfig:
    """Database connection configuration"""
    host: str
    user: str
    password: str
    database: str
    port: int = 5432
    schema: Optional[str] = None

@dataclass
class S3Config:
    """AWS S3 configuration"""
    bucket: str
    region: str
    prefix: str = "data/"
    access_key: str = None
    secret_key: str = None

@dataclass
class SnowflakeConfig:
    """Snowflake configuration"""
    account: str
    user: str
    password: str
    warehouse: str
    database: str
    schema: str
    region: str = "us-east-1"
    role: Optional[str] = None

@dataclass
class DatabricksConfig:
    """Databricks configuration"""
    host: str
    token: str
    cluster_id: Optional[str] = None

class ConfigManager:
    """Manages environment-specific configurations"""
    
    def __init__(self, environment: str = "dev"):
        self.environment = environment
        self.config_file = f"config/{environment}.yaml"
        self.load_config()
    
    def load_config(self) -> Dict[str, Any]:
        """Load configuration from YAML file"""
        try:
            with open(self.config_file, 'r') as f:
                self.config = yaml.safe_load(f)
        except FileNotFoundError:
            logging.warning(f"Config file {self.config_file} not found. Using environment variables.")
            self.config = {}
        
        return self.config
    
    def get_snowflake_config(self) -> SnowflakeConfig:
        """Get Snowflake configuration"""
        return SnowflakeConfig(
            account=os.getenv("SNOWFLAKE_ACCOUNT") or self.config.get("snowflake", {}).get("account"),
            user=os.getenv("SNOWFLAKE_USER") or self.config.get("snowflake", {}).get("user"),
            password=os.getenv("SNOWFLAKE_PASSWORD") or self.config.get("snowflake", {}).get("password"),
            warehouse=os.getenv("SNOWFLAKE_WAREHOUSE") or self.config.get("snowflake", {}).get("warehouse"),
            database=os.getenv("SNOWFLAKE_DATABASE") or self.config.get("snowflake", {}).get("database"),
            schema=os.getenv("SNOWFLAKE_SCHEMA") or self.config.get("snowflake", {}).get("schema"),
        )
    
    def get_databricks_config(self) -> DatabricksConfig:
        """Get Databricks configuration"""
        return DatabricksConfig(
            host=os.getenv("DATABRICKS_HOST") or self.config.get("databricks", {}).get("host"),
            token=os.getenv("DATABRICKS_TOKEN") or self.config.get("databricks", {}).get("token"),
        )
    
    def get_s3_config(self) -> S3Config:
        """Get S3 configuration"""
        return S3Config(
            bucket=os.getenv("S3_BUCKET") or self.config.get("s3", {}).get("bucket"),
            region=os.getenv("AWS_REGION") or self.config.get("s3", {}).get("region", "us-east-1"),
            prefix=self.config.get("s3", {}).get("prefix", "data/"),
        )

class LoggingConfig:
    """Centralized logging configuration"""
    
    @staticmethod
    def setup_logging(name: str, log_level: str = "INFO") -> logging.Logger:
        """Setup structured logging"""
        logger = logging.getLogger(name)
        logger.setLevel(log_level)
        
        handler = logging.StreamHandler()
        formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
        
        return logger

# Global config instance
config_manager = ConfigManager(os.getenv("ENVIRONMENT", "dev"))
