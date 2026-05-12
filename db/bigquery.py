"""
orgintel.db.bigquery
--------------------
BigQuery client initialisation, query gateway, dataset management,
and metadata table utilities.

All collectors and scripts that touch BigQuery import from here.
No BigQuery query runs outside of execute_query() — cost is always
estimated before execution and logged after.
"""
import os
from datetime import datetime, timezone
from typing import Optional
from dotenv import load_dotenv
from google.cloud import bigquery
from google.api_core.exceptions import NotFound

load_dotenv()

from .bigquery_schema import (
    DATASET_ID,
    TABLE_PATENT_INDEX_METADATA_FULL,
    TABLE_PATENT_ASSIGNEE_INDEX,
    TABLE_PATENT_CPC_INDEX,
    TABLE_PATENT_FAMILY_INDEX,
    METADATA_SCHEMA,
)

# Configurations for BigQuery client and query execution

def _get_stale_days() -> int:
    val = os.getenv("ORGINTEL_STALE_DAYS", "30")
    try:
        return int(val)
    except (TypeError, ValueError):
        raise ValueError(
            f"ORGINTEL_STALE_DAYS must be an integer, got: '{val}'"
        )

def _get_max_query_gb() -> float:
    val = os.getenv("BIGQUERY_MAX_QUERY_GB", "100.0")
    try:
        return float(val)
    except (TypeError, ValueError):
        raise ValueError(
            f"BIGQUERY_MAX_QUERY_GB must be a number, got: '{val}'"
        )

def _get_usage_monthly_limit_gb() -> float:
    val = os.getenv("BIGQUERY_MONTHLY_LIMIT_GB", "1000.0")
    try:
        return float(val)
    except (TypeError, ValueError):
        raise ValueError(
            f"BIGQUERY_MONTHLY_LIMIT_GB must be a number, got: '{val}'"
        )

# Client
def get_client(project_id: Optional[str] = None) -> bigquery.Client:
    """
    Create and return an authenticated BigQuery client.
    Reads GCP_PROJECT_ID and GOOGLE_APPLICATION_CREDENTIALS from .env.
    """
    project_id = project_id or os.getenv("GCP_PROJECT_ID")
    if not project_id:
        raise ValueError(
            "GCP_PROJECT_ID not set. Add it to your .env file."
        )
    if not os.getenv("GOOGLE_APPLICATION_CREDENTIALS"):
        raise ValueError(
            "GOOGLE_APPLICATION_CREDENTIALS not set. "
            "Add the path to your service account JSON in your .env file."
        )
    return bigquery.Client(project=project_id)

# BigQuery custom exceptions

class QueryCostError(Exception):
    """Raised when a query's estimated cost exceeds the configured cap."""

    def __init__(self, estimated_gb: float, limit_gb: float):
        self.estimated_gb = estimated_gb
        self.limit_gb = limit_gb
        super().__init__(
            f"Query estimated at {estimated_gb:.2f} GB exceeds the "
            f"{limit_gb:.2f} GB cap. Increase BIGQUERY_MAX_QUERY_GB "
            f"in your .env to allow this query."
        )

# Query Gateway
def estimate_query(client: bigquery.Client, sql: str) -> float:
    """
    Dry-run a query and return the estimated cost in GB.
    Never bills any quota — safe to call freely.

    Returns:
        Estimated cost in GB.
    """
    job_config = bigquery.QueryJobConfig(
        dry_run=True,
        use_query_cache=False,
    )
    job = client.query(sql, job_config=job_config)
    return job.total_bytes_processed / (1000 ** 3)


def execute_query(
        client: bigquery.Client,
        sql: str,
        max_gb: Optional[float] = None,
        destination: Optional[str] = None,
        write_disposition: str = "WRITE_TRUNCATE",
        use_cache: bool = True,
) -> bigquery.table.RowIterator:
    """
    Estimate then execute a BigQuery query.

    Raises QueryCostError if the estimated cost exceeds max_gb.
    All internal library queries route through here so cost is always
    checked and the query is never run blind.

    Args:
        client:            Authenticated BigQuery client.
        sql:               SQL query string to execute.
        max_gb:            Cost cap in GB. Defaults to BIGQUERY_MAX_QUERY_GB
                           from .env.
        destination:       Optional fully-qualified table ref to write results
                           to (e.g. "project.dataset.table"). If None, results
                           are returned as a RowIterator.
        write_disposition: How to handle existing destination table.
                           WRITE_TRUNCATE (default) | WRITE_APPEND | WRITE_EMPTY
        use_cache:         Whether to allow BigQuery query result caching.
                           Set False for index creation jobs.

    Returns:
        RowIterator over query results.

    Raises:
        QueryCostError: If estimated cost exceeds max_gb.
    """
    cap = max_gb if max_gb is not None else _get_max_query_gb()

    estimated_gb = estimate_query(client, sql)
    if estimated_gb > cap:
        raise QueryCostError(estimated_gb, cap)

    job_config = bigquery.QueryJobConfig(use_query_cache=use_cache)

    if destination:
        job_config.destination = destination
        job_config.write_disposition = write_disposition

    job = client.query(sql, job_config=job_config)
    return job.result()


# Dataset check/creation
def ensure_dataset(client: bigquery.Client) -> bigquery.Dataset:
    """Create the orgintel dataset in the user's project if missing."""
    dataset = bigquery.Dataset(f"{client.project}.{DATASET_ID}")
    # Apparently query source and destination must be co-located - so region is US
    dataset.location = "US"
    return client.create_dataset(dataset, exists_ok=True)

# Metadata table management
def metadata_table_exists(client: bigquery.Client) -> bool:
    """Return True if patent_index_metadata exists in the project."""
    try:
        client.get_table(
            f"{client.project}.{TABLE_PATENT_INDEX_METADATA_FULL}"
        )
        return True
    except NotFound:
        return False


def ensure_metadata_table(client: bigquery.Client) -> bigquery.Table:
    """Create patent_index_metadata if missing. Safe to call repeatedly."""
    table = bigquery.Table(
        f"{client.project}.{TABLE_PATENT_INDEX_METADATA_FULL}",
        schema=METADATA_SCHEMA,
    )
    return client.create_table(table, exists_ok=True)


def get_metadata(client: bigquery.Client) -> dict[str, dict]:
    """
    Read all rows from patent_index_metadata.
    Returns a dict keyed by index_name, empty dict if table missing.
    Routes through execute_query — cost checked before execution.
    """
    if not metadata_table_exists(client):
        return {}

    sql = (
        f"SELECT * FROM "
        f"`{client.project}.{TABLE_PATENT_INDEX_METADATA_FULL}` "
        f"ORDER BY last_updated DESC"
    )
    rows = execute_query(client, sql, max_gb=0.1)
    return {row["index_name"]: dict(row) for row in rows}


def upsert_metadata(
        client: bigquery.Client,
        index_name: str,
        rows_written: Optional[int],
        gb_billed: Optional[float],
) -> None:
    """
    Insert or update a metadata row for a given index.
    Sets created_at only on first insert; always updates last_updated.
    Routes through execute_query — cost checked before execution.
    """
    ensure_metadata_table(client)

    try:
        built_by = client.get_service_account_email()
    except Exception:
        built_by = "unknown"

    now = datetime.now(timezone.utc).isoformat()
    table = f"`{client.project}.{TABLE_PATENT_INDEX_METADATA_FULL}`"
    rows_val = rows_written if rows_written is not None else "NULL"
    gb_val = f"{gb_billed:.4f}" if gb_billed is not None else "NULL"

    sql = f"""
        MERGE {table} AS target
        USING (
            SELECT
                '{index_name}'     AS index_name,
                '{now}'            AS last_updated,
                {rows_val}         AS rows_written,
                {gb_val}           AS gb_billed,
                '{built_by}'       AS built_by,
                '{client.project}' AS project_id
        ) AS source
        ON target.index_name = source.index_name
        WHEN MATCHED THEN UPDATE SET
            last_updated = source.last_updated,
            rows_written = source.rows_written,
            gb_billed    = source.gb_billed,
            built_by     = source.built_by
        WHEN NOT MATCHED THEN INSERT (
            index_name, created_at, last_updated,
            rows_written, gb_billed, built_by, project_id
        ) VALUES (
            source.index_name, source.last_updated, source.last_updated,
            source.rows_written, source.gb_billed,
            source.built_by, source.project_id
        )
    """
    execute_query(client, sql, max_gb=0.1)


def _get_row_count(client: bigquery.Client, table_ref: str) -> Optional[int]:
    """Return the row count of a table, or None on failure."""
    try:
        return client.get_table(table_ref).num_rows
    except Exception:
        return None


# Health check
def check_bigquery_ready(client: bigquery.Client) -> list[str]:
    """
    Lightweight connectivity and metadata check.
    Returns a list of warning strings — empty list means all clear.
    Called by config.py before any collector runs.
    """
    warnings = []

    if not metadata_table_exists(client):
        warnings.append(
            "BigQuery index metadata table not found. "
            "Run: python scripts/setup_bigquery_patent_index.py"
        )
        return warnings

    metadata = get_metadata(client)
    expected = [
        TABLE_PATENT_ASSIGNEE_INDEX,
        TABLE_PATENT_CPC_INDEX,
        TABLE_PATENT_FAMILY_INDEX,
    ]

    for name in expected:
        if name not in metadata:
            warnings.append(
                f"Index '{name}' has no metadata record — may not have "
                f"been built. Re-run: python scripts/setup_bigquery_patent_index.py"
            )
            continue

        last_updated = metadata[name].get("last_updated")
        if not last_updated:
            continue

        if isinstance(last_updated, str):
            last_updated = datetime.fromisoformat(last_updated)
        if last_updated.tzinfo is None:
            last_updated = last_updated.replace(tzinfo=timezone.utc)

        age = (datetime.now(timezone.utc) - last_updated).days
        if age > _get_stale_days():
            warnings.append(
                f"Index '{name}' is {age} days old and may be stale. "
                f"Consider re-running: python scripts/setup_bigquery_patent_index.py"
            )

    return warnings

# Usage checker
def get_monthly_usage_gb(client: bigquery.Client) -> dict:
    """
    Query INFORMATION_SCHEMA to get current month's BigQuery usage.
    Returns a dict with gb_used, gb_remaining, and pct_used.
    Note: INFORMATION_SCHEMA is regionalized — must match dataset region (US).
    """
    from datetime import date

    first_of_month = date.today().replace(day=1).isoformat()

    sql = f"""
        SELECT
            ROUND(SUM(total_bytes_billed) / (1000 * 1000 * 1000), 2)
                AS gb_billed
        FROM `region-us`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
        WHERE job_type = 'QUERY'
        AND DATE(creation_time) >= '{first_of_month}'
        AND cache_hit = FALSE
    """

    # INFORMATION_SCHEMA queries are metadata — tiny cost
    rows = list(execute_query(client, sql, max_gb=0.1))
    gb_used = float(rows[0]["gb_billed"] or 0.0)
    monthly_limit = _get_usage_monthly_limit_gb()
    gb_remaining = max(0.0, monthly_limit - gb_used)
    pct_used = (gb_used / monthly_limit) * 100

    return {
        "gb_used": gb_used,
        "gb_remaining": gb_remaining,
        "pct_used": round(pct_used, 1),
        "monthly_limit_gb": monthly_limit,
        "month_start": first_of_month,
    }