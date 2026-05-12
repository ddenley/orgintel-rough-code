"""
orgintel.db.bigquery_schema
---------------------------
Table identifiers, schema definitions
for OrgIntel's BigQuery infrastructure.
"""
from google.cloud import bigquery

# Dataset and table IDs
DATASET_ID = "orgintel"
TABLE_PATENT_INDEX_METADATA = "patent_index_metadata"
TABLE_PATENT_INDEX_METADATA_FULL = f"{DATASET_ID}.{TABLE_PATENT_INDEX_METADATA}"
TABLE_PATENT_ASSIGNEE_INDEX = "patent_assignee_index"
TABLE_PATENT_ASSIGNEE_INDEX_FULL = f"{DATASET_ID}.{TABLE_PATENT_ASSIGNEE_INDEX}"
TABLE_PATENT_CPC_INDEX = "patent_cpc_index"
TABLE_PATENT_CPC_INDEX_FULL = f"{DATASET_ID}.{TABLE_PATENT_CPC_INDEX}"
TABLE_PATENT_FAMILY_INDEX = "patent_family_index"
TABLE_PATENT_FAMILY_INDEX_FULL = f"{DATASET_ID}.{TABLE_PATENT_FAMILY_INDEX}"


# Table schemas
# Used to determine when the index schemas were last updated - which project - e.t.c.
METADATA_SCHEMA = [
    bigquery.SchemaField("index_name",   "STRING",    mode="REQUIRED"),
    bigquery.SchemaField("created_at",   "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("last_updated", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("rows_written", "INTEGER",   mode="NULLABLE"),
    bigquery.SchemaField("gb_billed",    "FLOAT",     mode="NULLABLE"),
    bigquery.SchemaField("built_by",     "STRING",    mode="NULLABLE"),
    bigquery.SchemaField("project_id",   "STRING",    mode="REQUIRED"),
]

# Schemas for the indexing of the public patent database
ASSIGNEE_INDEX_SCHEMA = [
    bigquery.SchemaField("publication_number", "STRING",  mode="REQUIRED"),
    bigquery.SchemaField("assignee_name",       "STRING",  mode="NULLABLE"),
    bigquery.SchemaField("country_code",        "STRING",  mode="NULLABLE"),
    bigquery.SchemaField("filing_date",         "INTEGER", mode="NULLABLE"),
]

CPC_INDEX_SCHEMA = [
    bigquery.SchemaField("publication_number", "STRING",  mode="REQUIRED"),
    bigquery.SchemaField("cpc_code",           "STRING",  mode="NULLABLE"),
    bigquery.SchemaField("inventive",          "BOOLEAN", mode="NULLABLE"),
    bigquery.SchemaField("country_code",       "STRING",  mode="NULLABLE"),
    bigquery.SchemaField("filing_date",        "INTEGER", mode="NULLABLE"),
]

FAMILY_INDEX_SCHEMA = [
    bigquery.SchemaField("publication_number", "STRING",  mode="REQUIRED"),
    bigquery.SchemaField("family_id",          "STRING",  mode="NULLABLE"),
    bigquery.SchemaField("country_code",       "STRING",  mode="NULLABLE"),
    bigquery.SchemaField("filing_date",        "INTEGER", mode="NULLABLE"),
]

PATENT_INDEX_TABLE_CREATORS= [
    {
        "name":        TABLE_PATENT_ASSIGNEE_INDEX,
        "full":        TABLE_PATENT_ASSIGNEE_INDEX_FULL,
        "description": "Maps publication numbers to harmonised assignee names",
        "schema":      ASSIGNEE_INDEX_SCHEMA,
        "sql": """
            SELECT
                p.publication_number,
                ah.name AS assignee_name,
                p.country_code,
                p.filing_date
            FROM `patents-public-data.patents.publications` AS p,
            UNNEST(p.assignee_harmonized) AS ah
        """,
    },
    {
        "name":        TABLE_PATENT_CPC_INDEX,
        "full":        TABLE_PATENT_CPC_INDEX_FULL,
        "description": "Maps publication numbers to CPC classification codes",
        "schema":      CPC_INDEX_SCHEMA,
        "sql": """
            SELECT
                p.publication_number,
                c.code AS cpc_code,
                c.inventive,
                p.country_code,
                p.filing_date
            FROM `patents-public-data.patents.publications` AS p,
            UNNEST(p.cpc) AS c
        """,
    },
    {
        "name":        TABLE_PATENT_FAMILY_INDEX,
        "full":        TABLE_PATENT_FAMILY_INDEX_FULL,
        "description": "Maps publication numbers to patent family IDs",
        "schema":      FAMILY_INDEX_SCHEMA,
        "sql": """
            SELECT
                p.publication_number,
                p.family_id,
                p.country_code,
                p.filing_date
            FROM `patents-public-data.patents.publications` AS p
        """,
    },
]