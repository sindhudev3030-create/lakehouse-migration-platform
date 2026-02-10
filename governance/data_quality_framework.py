# Data Governance and Quality Framework

import pandas as pd
import logging
from typing import Dict, List, Any, Optional
from datetime import datetime
import json
from abc import ABC, abstractmethod
import re
import hashlib

logger = logging.getLogger(__name__)

class PII_PATTERNS:
    """Common PII detection patterns"""
    EMAIL = r'\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}\b'
    PHONE = r'(\d{3}[-.\s]??\d{3}[-.\s]??\d{4}|\(\d{3}\)\s*\d{3}[-.\s]??\d{4})'
    SSN = r'\b\d{3}-\d{2}-\d{4}\b'
    CREDIT_CARD = r'\b(?:\d{4}[-\s]?){3}\d{4}\b'
    DATE_OF_BIRTH = r'\b(?:19|20)\d{2}-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01])\b'

class DataQualityRule:
    """Base class for data quality rules"""
    
    def __init__(self, rule_name: str):
        self.rule_name = rule_name
        self.failures = []
    
    def validate(self, df: pd.DataFrame) -> bool:
        """Validate dataset against rule"""
        raise NotImplementedError
    
    def get_report(self) -> Dict[str, Any]:
        """Get validation report"""
        return {
            "rule": self.rule_name,
            "passed": len(self.failures) == 0,
            "failures": self.failures
        }

class NullnessRule(DataQualityRule):
    """Check column nullness"""
    
    def __init__(self, columns: List[str], threshold: float = 0.0):
        """
        Args:
            columns: Columns to check for nulls
            threshold: Maximum allowed null percentage (0-100)
        """
        super().__init__("Nullness Check")
        self.columns = columns
        self.threshold = threshold
    
    def validate(self, df: pd.DataFrame) -> bool:
        for col in self.columns:
            null_percentage = (df[col].isnull().sum() / len(df)) * 100
            if null_percentage > self.threshold:
                self.failures.append({
                    "column": col,
                    "null_percentage": null_percentage,
                    "threshold": self.threshold
                })
        return len(self.failures) == 0

class UniquenessRule(DataQualityRule):
    """Check column uniqueness"""
    
    def __init__(self, columns: List[str]):
        super().__init__("Uniqueness Check")
        self.columns = columns
    
    def validate(self, df: pd.DataFrame) -> bool:
        for col in self.columns:
            duplicates = df[col].duplicated().sum()
            if duplicates > 0:
                self.failures.append({
                    "column": col,
                    "duplicate_count": duplicates,
                    "duplicate_percentage": (duplicates / len(df)) * 100
                })
        return len(self.failures) == 0

class RangeRule(DataQualityRule):
    """Check numeric range"""
    
    def __init__(self, column: str, min_value: float = None, max_value: float = None):
        super().__init__("Range Check")
        self.column = column
        self.min_value = min_value
        self.max_value = max_value
    
    def validate(self, df: pd.DataFrame) -> bool:
        col_data = df[self.column]
        
        if self.min_value is not None:
            below_min = (col_data < self.min_value).sum()
            if below_min > 0:
                self.failures.append({
                    "column": self.column,
                    "issue": f"Values below minimum {self.min_value}",
                    "count": below_min
                })
        
        if self.max_value is not None:
            above_max = (col_data > self.max_value).sum()
            if above_max > 0:
                self.failures.append({
                    "column": self.column,
                    "issue": f"Values above maximum {self.max_value}",
                    "count": above_max
                })
        
        return len(self.failures) == 0

class PIIDetector:
    """Detect Personally Identifiable Information in data"""
    
    @staticmethod
    def detect_pii(df: pd.DataFrame) -> Dict[str, List[str]]:
        """
        Detect PII in DataFrame
        
        Returns:
            Dict mapping column names to detected PII types
        """
        pii_findings = {}
        
        for column in df.select_dtypes(include=['object']).columns:
            column_pii = []
            
            # Sample data (check first 1000 rows)
            sample = df[column].astype(str).head(1000)
            
            # Check for email
            if sample.apply(lambda x: bool(re.search(PII_PATTERNS.EMAIL, x))).any():
                column_pii.append("EMAIL")
            
            # Check for phone
            if sample.apply(lambda x: bool(re.search(PII_PATTERNS.PHONE, x))).any():
                column_pii.append("PHONE")
            
            # Check for SSN
            if sample.apply(lambda x: bool(re.search(PII_PATTERNS.SSN, x))).any():
                column_pii.append("SSN")
            
            # Check for credit card
            if sample.apply(lambda x: bool(re.search(PII_PATTERNS.CREDIT_CARD, x))).any():
                column_pii.append("CREDIT_CARD")
            
            if column_pii:
                pii_findings[column] = column_pii
        
        return pii_findings

class DataLineageTracker:
    """Track data lineage and transformations"""
    
    def __init__(self):
        self.lineage_records = []
    
    def track_transformation(
        self,
        source_table: str,
        target_table: str,
        transformation_type: str,
        columns_used: List[str],
        metadata: Dict[str, Any] = None
    ):
        """Track a data transformation"""
        record = {
            "source": source_table,
            "target": target_table,
            "transformation": transformation_type,
            "columns": columns_used,
            "timestamp": datetime.utcnow().isoformat(),
            "metadata": metadata or {}
        }
        self.lineage_records.append(record)
    
    def get_lineage_for_table(self, table_name: str) -> List[Dict]:
        """Get all transformations for a table"""
        return [r for r in self.lineage_records if r['target'] == table_name]

class DataLakeMetadataManager:
    """Manage data lake metadata and schema"""
    
    def __init__(self):
        self.schemas = {}
        self.table_metadata = {}
    
    def register_table(
        self,
        table_name: str,
        schema: Dict[str, str],
        description: str,
        owner: str,
        classification: str = "general"
    ):
        """Register table in metadata store"""
        self.table_metadata[table_name] = {
            "schema": schema,
            "description": description,
            "owner": owner,
            "classification": classification,
            "created_at": datetime.utcnow().isoformat()
        }
    
    def get_table_metadata(self, table_name: str) -> Dict:
        """Get table metadata"""
        return self.table_metadata.get(table_name, {})

class DataMasking:
    """Apply data masking for sensitive information"""
    
    @staticmethod
    def mask_email(email: str) -> str:
        """Mask email address"""
        parts = email.split('@')
        masked = parts[0][:2] + '*' * (len(parts[0]) - 2) + '@' + parts[1]
        return masked
    
    @staticmethod
    def mask_phone(phone: str) -> str:
        """Mask phone number"""
        digits = re.sub(r'\D', '', phone)
        masked = digits[:3] + '*' * (len(digits) - 6) + digits[-3:]
        return masked
    
    @staticmethod
    def mask_ssn(ssn: str) -> str:
        """Mask SSN"""
        return "***-**-" + ssn[-4:]
    
    @staticmethod
    def hash_field(value: str) -> str:
        """Hash value for anonymization"""
        return hashlib.sha256(str(value).encode()).hexdigest()

class RBACManager:
    """Role-Based Access Control management"""
    
    def __init__(self):
        self.roles = {}
        self.permissions = {}
    
    def create_role(self, role_name: str, permissions: List[str]):
        """Create new role with permissions"""
        self.roles[role_name] = permissions
    
    def grant_role(self, user: str, role: str):
        """Grant role to user"""
        if role not in self.roles:
            raise ValueError(f"Role {role} does not exist")
        
        if user not in self.permissions:
            self.permissions[user] = []
        
        self.permissions[user].extend(self.roles[role])
    
    def has_permission(self, user: str, resource: str, action: str) -> bool:
        """Check if user has permission"""
        required_permission = f"{action}:{resource}"
        user_permissions = self.permissions.get(user, [])
        return required_permission in user_permissions or "*" in user_permissions
