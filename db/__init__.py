"""
orgintel.db
-----------
Database connectivity and infrastructure utilities.

Provides:
    - BigQuery client initialisation and authentication
    - Dataset and metadata table management
    - Schema definitions for OrgIntel's internal tables
    - Startup health checks for downstream collectors
"""

from .bigquery import (
    get_client,
    estimate_query,
    execute_query,
    ensure_dataset,
    ensure_metadata_table,
    metadata_table_exists,
    get_metadata,
    upsert_metadata,
    check_bigquery_ready,
    QueryCostError,
    get_monthly_usage_gb,
)

from .bigquery_schema import (
    DATASET_ID,
    TABLE_PATENT_INDEX_METADATA,
    TABLE_PATENT_INDEX_METADATA_FULL,
    TABLE_PATENT_ASSIGNEE_INDEX,
    TABLE_PATENT_ASSIGNEE_INDEX_FULL,
    TABLE_PATENT_CPC_INDEX,
    TABLE_PATENT_CPC_INDEX_FULL,
    TABLE_PATENT_FAMILY_INDEX,
    TABLE_PATENT_FAMILY_INDEX_FULL,
    METADATA_SCHEMA,
    ASSIGNEE_INDEX_SCHEMA,
    CPC_INDEX_SCHEMA,
    FAMILY_INDEX_SCHEMA,
    PATENT_INDEX_TABLE_CREATORS
)

__all__ = [
    # Get client for interacting with BigQuery
    "get_client",

    # Query gateway - pattern - all queries should go through either of these methods, which will check cost before executing
    "estimate_query",
    "execute_query",

    # Checks if orgintel database exists on users BigQuery project, creates if not
    "ensure_dataset",

    # Checks if metadata table exists, checks indexes are populated, checks how fresh index is
    "check_bigquery_ready",

    # Exception for when a query exceeds the cost threshold defined in .env
    "QueryCostError",

    # Get the usage of BigQuery in GB for the current month, to help users monitor their allowance usage
    "get_monthly_usage_gb"
]