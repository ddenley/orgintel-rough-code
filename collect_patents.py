"""
collect_patents.py
------------------
Collects full patent records for a list of companies from Google
Patents via BigQuery. Filters directly by assignee_harmonized.name
so BigQuery only scans the compact assignee column to find matching
rows, then reads selected columns only for those rows.

Usage:
    python collect_patents.py --companies companies/semiconductors.txt
    python collect_patents.py --companies companies/semiconductors.txt --output patents.jsonl
    python collect_patents.py --companies companies/semiconductors.txt --min-patents 10

Input file format (.txt):
    One search term per line. Lines starting with # are ignored.

Output:
    JSONL file — one complete patent record per line.
    Each record tagged with _search_term and _canonical_names fields.
"""

import json
import time
import argparse
from datetime import datetime
from pathlib import Path

from google.cloud import bigquery
from sqlalchemy import text

# ---------------------------------------------------------------------------
# BigQuery query — filtered by assignee name directly
#
# Drops: HTML columns, uspc, fi, fterm, locarno, parent, child,
#        examiner, entity_status, spif_*, pct_number,
#        application_number_formatted, raw inventor/assignee arrays
#
# Filter strategy: WHERE EXISTS (SELECT 1 FROM UNNEST(assignee_harmonized)
# WHERE name IN UNNEST(@names)) scans only the compact assignee column
# to find matching rows, then reads selected columns for those rows only.
# ---------------------------------------------------------------------------

# MVP columns only — drops claims, description, citations, ipc, priority_claims
# to minimise BigQuery scan cost. Full text via PatentsView bulk files later.
FULL_RECORD_SQL = """
SELECT
    p.publication_number,
    p.application_number,
    p.country_code,
    p.kind_code,
    p.family_id,
    p.filing_date,
    p.publication_date,
    p.grant_date,
    p.priority_date,

    ARRAY(
        SELECT AS STRUCT tl.text, tl.language
        FROM UNNEST(p.title_localized) tl
    ) AS titles,

    ARRAY(
        SELECT AS STRUCT al.text, al.language
        FROM UNNEST(p.abstract_localized) al
    ) AS abstracts,

    ARRAY(
        SELECT AS STRUCT ah.name, ah.country_code
        FROM UNNEST(p.assignee_harmonized) ah
    ) AS assignees,

    ARRAY(
        SELECT AS STRUCT ih.name, ih.country_code
        FROM UNNEST(p.inventor_harmonized) ih
    ) AS inventors,

    ARRAY(
        SELECT AS STRUCT c.code, c.inventive
        FROM UNNEST(p.cpc) c
    ) AS cpc_codes

FROM `patents-public-data.patents.publications` AS p
WHERE EXISTS (
    SELECT 1 FROM UNNEST(p.assignee_harmonized) AS ah
    WHERE ah.name IN UNNEST(@assignee_names)
)
AND p.filing_date >= 20000101
"""

CALIBRATION_CAP_GB = 50  # hard cap for calibration query


# ---------------------------------------------------------------------------
# Local index helpers
# ---------------------------------------------------------------------------

def load_companies(filepath: str) -> list[str]:
    path = Path(filepath)
    if not path.exists():
        raise FileNotFoundError(f"Companies file not found: {filepath}")
    terms = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            terms.append(line)
    if not terms:
        raise ValueError(f"No company terms found in {filepath}")
    return terms


def discover_canonical_names(
    search_term: str,
    min_patents: int = 10,
) -> list[tuple[str, int]]:
    from orgintel.db.postgres import get_connection
    with get_connection() as conn:
        rows = conn.execute(text("""
            SELECT assignee_name, COUNT(*) as patents
            FROM patent_assignee_index
            WHERE assignee_name ILIKE :term
            GROUP BY assignee_name
            HAVING COUNT(*) >= :min_patents
            ORDER BY patents DESC
        """), {"term": f"%{search_term}%", "min_patents": min_patents}).fetchall()
    return [(row[0], row[1]) for row in rows]


def count_patents_for_names(canonical_names: list[str]) -> int:
    """Count distinct publication numbers for a set of canonical names."""
    from orgintel.db.postgres import get_connection
    placeholders = ", ".join(f":v{i}" for i in range(len(canonical_names)))
    params = {f"v{i}": v for i, v in enumerate(canonical_names)}
    with get_connection() as conn:
        row = conn.execute(text(f"""
            SELECT COUNT(DISTINCT publication_number)
            FROM patent_assignee_index
            WHERE assignee_name IN ({placeholders})
        """), params).fetchone()
    return row[0] if row else 0


# ---------------------------------------------------------------------------
# Canonical name review
# ---------------------------------------------------------------------------

def confirm_canonical_names(
    term: str,
    canonical: list[tuple[str, int]],
) -> list[tuple[str, int]]:
    print(f"\n  Found {len(canonical)} canonical name(s) for '{term}':")
    for i, (name, count) in enumerate(canonical):
        print(f"    {i+1:>3}. {name:<50} ({count:,} patents)")

    print()
    choice = input(
        f"  [y] Accept all  [n] Review one by one  [s] Skip '{term}': "
    ).strip().lower()

    if choice == "s":
        print(f"  Skipping '{term}'")
        return []
    if choice == "y":
        return canonical
    if choice == "n":
        approved = []
        print()
        for name, count in canonical:
            ans = input(
                f"    Include '{name}' ({count:,} patents)? [y/N]: "
            ).strip().lower()
            if ans == "y":
                approved.append((name, count))
        if not approved:
            print(f"  No names approved — skipping '{term}'")
        else:
            print(f"  Approved {len(approved)} / {len(canonical)} names")
        return approved
    return canonical  # default accept all


# ---------------------------------------------------------------------------
# Estimation
# ---------------------------------------------------------------------------

def dry_run_cost(client: bigquery.Client, names: list[str]) -> float:
    """Dry-run the assignee-filtered query to get estimated GB. Free."""
    job_config = bigquery.QueryJobConfig(
        dry_run=True,
        use_query_cache=False,
        query_parameters=[
            bigquery.ArrayQueryParameter("assignee_names", "STRING", names)
        ]
    )
    job = client.query(FULL_RECORD_SQL, job_config=job_config)
    return job.total_bytes_processed / (1_000 ** 3)


def calibrate(client: bigquery.Client, names: list[str]) -> tuple[float, float]:
    """
    Run a real small query using known STMicro assignee names to measure:
    - bytes_per_patent: actual BQ bytes processed per returned row
    - avg_json_bytes: actual JSON output bytes per row
    Returns (bytes_per_patent, avg_json_bytes).
    """
    # Use a LIMIT to keep calibration small and cheap
    calibration_sql = FULL_RECORD_SQL.rstrip() + "\nLIMIT 100"

    job_config = bigquery.QueryJobConfig(
        maximum_bytes_billed=CALIBRATION_CAP_GB * 1_000**3,
        query_parameters=[
            bigquery.ArrayQueryParameter("assignee_names", "STRING", names)
        ]
    )
    job = client.query(calibration_sql, job_config=job_config)
    while not job.done():
        time.sleep(2)
        job.reload()

    try:
        rows = list(job.result())
    except Exception as e:
        if "bytesBilledLimitExceeded" in str(e):
            raise RuntimeError(
                f"Calibration exceeded {CALIBRATION_CAP_GB}GB cap. "
                f"description_localized is too large for the free tier. "
                f"Consider removing claims/description from the query."
            )
        raise

    if not rows:
        raise RuntimeError("Calibration returned no rows")

    bytes_processed = job.total_bytes_processed or 0
    bytes_per_patent = bytes_processed / len(rows)

    total_json = sum(
        len(row_to_json(dict(r), "", []).encode("utf-8"))
        for r in rows
    )
    avg_json_bytes = total_json / len(rows)

    return bytes_per_patent, avg_json_bytes


def estimate_collection(
    patent_count: int,
    bytes_per_patent: float,
    avg_json_bytes: float,
) -> tuple[float, float]:
    estimated_gb     = (bytes_per_patent * patent_count) / (1_000 ** 3)
    estimated_disk_mb = (avg_json_bytes  * patent_count) / (1_024 ** 2)
    return estimated_gb, estimated_disk_mb


# ---------------------------------------------------------------------------
# Row serialisation
# ---------------------------------------------------------------------------

def row_to_json(row: dict, search_term: str, canonical_names: list[str]) -> str:
    def convert(obj):
        if hasattr(obj, '_asdict'):
            return {k: convert(v) for k, v in obj._asdict().items()}
        if isinstance(obj, list):
            return [convert(i) for i in obj]
        if isinstance(obj, dict):
            return {k: convert(v) for k, v in obj.items()}
        return obj
    record = convert(row)
    record["_search_term"]     = search_term
    record["_canonical_names"] = canonical_names
    return json.dumps(record, ensure_ascii=False, default=str)


# ---------------------------------------------------------------------------
# Collection
# ---------------------------------------------------------------------------

def fetch_records_to_file(
    client: bigquery.Client,
    names: list[str],
    output_path,
    name_to_company: dict,
    all_names: list[str],
) -> int:
    """
    Fetch all records matching the approved assignee names and stream
    directly to file — never loads full dataset into memory.
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ArrayQueryParameter("assignee_names", "STRING", names)
        ]
    )
    job = client.query(FULL_RECORD_SQL, job_config=job_config)
    while not job.done():
        time.sleep(5)
        job.reload()

    if job.errors:
        raise RuntimeError(f"BigQuery job failed: {job.errors}")

    actual_gb = (job.total_bytes_processed or 0) / 1_000**3
    print(f"  Actual cost: {actual_gb:.3f} GB", flush=True)

    total_written = 0
    with open(output_path, "w", encoding="utf-8") as f:
        for row in job.result():
            record = dict(row)
            # Tag with company based on assignee names
            matched_term  = "_unknown"
            matched_names = []
            for a in record.get("assignees", []):
                aname = a.get("name", "") if isinstance(a, dict) else str(a)
                if aname in name_to_company:
                    matched_term  = name_to_company[aname]
                    matched_names = [n for n in all_names
                                     if name_to_company.get(n) == matched_term]
                    break
            f.write(row_to_json(record, matched_term, matched_names) + "\n")
            total_written += 1
            if total_written % 10_000 == 0:
                print(f"  {total_written:,} records written...", flush=True)

    return total_written


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="Collect full patent records filtered by assignee name."
    )
    parser.add_argument("--companies", required=True)
    parser.add_argument("--output",    default=None)
    parser.add_argument("--min-patents", type=int, default=10)
    parser.add_argument("--yes", action="store_true",
                        help="Auto-accept all canonical names, skip review")
    args = parser.parse_args()

    if args.output is None:
        args.output = Path(args.companies).stem + "_patents.jsonl"
    output_path = Path(args.output)

    print(f"\n{'='*60}")
    print(f"OrgIntel — Patent Collection")
    print(f"{'='*60}")
    print(f"Companies file: {args.companies}")
    print(f"Output:         {output_path}")
    print(f"Min patents:    {args.min_patents}")
    print(f"Filter:         assignee_harmonized.name (no temp tables)")
    print(f"{'='*60}\n")

    try:
        search_terms = load_companies(args.companies)
    except (FileNotFoundError, ValueError) as e:
        print(f"✗ {e}")
        return

    print(f"Loaded {len(search_terms)} company search terms\n")

    from orgintel.db.bigquery import get_client, get_monthly_usage_gb
    client = get_client()
    print(f"✓ BigQuery connected: {client.project}\n")

    # -------------------------------------------------------------------------
    # Step 1 — Calibration using STMicro names (known to exist in index)
    # -------------------------------------------------------------------------
    print(f"{'='*60}")
    print(f"Step 1 — Calibration")
    print(f"{'='*60}")

    # Get STMicro canonical names for calibration
    stmicro_names = [n for n, _ in discover_canonical_names("stmicro", min_patents=10)]
    print(f"  Using {len(stmicro_names)} STMicro canonical names for calibration")

    # Dry-run first to show estimate
    try:
        dry_gb = dry_run_cost(client, stmicro_names)
        print(f"  Dry-run estimate for STMicro: ~{dry_gb:.2f} GB")
    except Exception as e:
        dry_gb = 0.0
        print(f"  Dry-run failed: {e}")

    bytes_per_patent = 50_000
    avg_json_bytes   = 10_000

    confirm_cal = input(
        f"\n  Run calibration with LIMIT 100? "
        f"(cap: {CALIBRATION_CAP_GB}GB, actual cost reported after) [y/N]: "
    ).strip().lower()

    if confirm_cal == "y":
        print(f"  Running...", end=" ", flush=True)
        try:
            bytes_per_patent, avg_json_bytes = calibrate(client, stmicro_names)
            actual_cal_gb = (bytes_per_patent * 100) / 1_000**3
            print(
                f"done  "
                f"(actual: {actual_cal_gb:.4f} GB  "
                f"{bytes_per_patent/1024:.1f} KB/patent BQ  "
                f"{avg_json_bytes/1024:.1f} KB/patent JSON)"
            )
        except RuntimeError as e:
            print(f"\n  ✗ {e}")
        except Exception as e:
            print(f"failed: {e}")
    else:
        print(f"  Skipped — using fallback estimates")

    # -------------------------------------------------------------------------
    # Step 2 — Canonical name review
    # -------------------------------------------------------------------------
    print(f"\n{'='*60}")
    print(f"Step 2 — Review canonical names")
    print(f"{'='*60}\n")

    company_data = []

    for term in search_terms:
        print(f"  Searching index for '{term}'...", end=" ", flush=True)
        canonical = discover_canonical_names(term, args.min_patents)
        if not canonical:
            print(f"no matches")
            continue
        print(f"{len(canonical)} names found")

        approved = canonical if args.yes else confirm_canonical_names(term, canonical)
        if not approved:
            continue

        approved_names = [name for name, _ in approved]
        patent_count   = count_patents_for_names(approved_names)

        est_gb, est_disk_mb = estimate_collection(
            patent_count, bytes_per_patent, avg_json_bytes
        )

        print(f"  → {patent_count:,} patents  "
              f"~{est_gb:.2f} GB BQ  "
              f"~{est_disk_mb:.0f} MB disk\n")

        company_data.append({
            "term":              term,
            "approved":          approved,
            "names":             approved_names,
            "patent_count":      patent_count,
            "estimated_gb":      est_gb,
            "estimated_disk_mb": est_disk_mb,
        })

    if not company_data:
        print("\n✗ No companies approved. Exiting.")
        return

    # -------------------------------------------------------------------------
    # Step 3 — Summary + confirmation
    # -------------------------------------------------------------------------
    total_patents  = sum(d["patent_count"]      for d in company_data)
    total_gb       = sum(d["estimated_gb"]       for d in company_data)
    total_disk_mb  = sum(d["estimated_disk_mb"]  for d in company_data)

    try:
        usage = get_monthly_usage_gb(client)
        usage_line = (f"Month-to-date: {usage['gb_used']:.1f} GB used  "
                      f"{usage['gb_remaining']:.1f} GB remaining")
    except Exception:
        usage_line = "Could not retrieve usage"

    print(f"{'='*60}")
    print(f"Step 3 — Collection summary")
    print(f"{'='*60}")
    print(f"  {'Company':<22} {'Patents':>8}  {'BQ cost':>9}  {'Disk':>9}")
    print(f"  {'-'*52}")
    for d in company_data:
        print(f"  {d['term']:<22} {d['patent_count']:>8,}  "
              f"{d['estimated_gb']:>7.2f} GB  "
              f"{d['estimated_disk_mb']:>6.0f} MB")
    print(f"  {'-'*52}")
    print(f"  {'TOTAL':<22} {total_patents:>8,}  "
          f"{total_gb:>7.2f} GB  "
          f"{total_disk_mb/1024:>6.1f} GB")
    print(f"{'='*60}")
    print(f"  {usage_line}")
    print(f"{'='*60}\n")

    confirm = input(
        f"Proceed? ~{total_gb:.1f} GB BQ quota, ~{total_disk_mb/1024:.1f} GB disk [y/N]: "
    ).strip().lower()
    if confirm != "y":
        print("\nAborted.")
        return

    # -------------------------------------------------------------------------
    # Step 4 — Collection (single query for all companies)
    # -------------------------------------------------------------------------
    print()
    print("Fetching all companies in a single BigQuery query...")
    print("(Cost is the same regardless of how many companies — one scan.)")
    print()

    # Build a lookup: assignee_name -> (term, names) for tagging output rows
    name_to_company = {}
    all_names = []
    for d in company_data:
        for name in d["names"]:
            name_to_company[name] = d["term"]
            all_names.append(name)

    total_written = 0
    start_time    = datetime.now()

    print(f"  Querying {len(all_names)} canonical names across {len(company_data)} companies...")
    try:
        total_written = fetch_records_to_file(
            client, all_names, output_path, name_to_company, all_names
        )
    except Exception as e:
        print(f"  ✗ Failed: {e}")
        return

    print(f"  ✓ {total_written:,} records written")

    elapsed = (datetime.now() - start_time).seconds
    size_mb = output_path.stat().st_size / 1e6

    print(f"{'='*60}")
    print(f"Complete")
    print(f"Total records:  {total_written:,}")
    print(f"Output:         {output_path} ({size_mb:.1f} MB)")
    print(f"Time:           {elapsed}s")
    print(f"{'='*60}\n")


if __name__ == "__main__":
    main()