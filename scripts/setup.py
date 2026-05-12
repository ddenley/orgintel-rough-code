"""
scripts/setup.py
----------------
Master setup script for OrgIntel.
Runs all one-time setup tasks in the correct order.

Usage:
    python scripts/setup.py                  # full setup
    python scripts/setup.py --dry-run        # estimate costs only
    python scripts/setup.py --force          # skip confirmation
"""

from orgintel.db.setup.setup_bigquery_patent_index import app

app()