"""
Loads one DP05 workbook into its own Bronze table: bronze.dp05_acs1y_<year>.

Design notes
------------
* One table per survey year, as the brief asks. It also matches how Census
  publishes (one vintage at a time) and lets us reload a single year without
  touching the others.
* Truncate + COPY inside one transaction. A failed load leaves the previous
  good copy in place, and re-running the task is always safe.
* Every column is TEXT except the row number / indent / year. Bronze never
  interprets "(X)" or "±41,340"; that's Silver's job.

Used two ways:
  - imported by the Airflow DAG (gets a psycopg2 connection from PostgresHook)
  - from the command line for local iteration:
        python load_bronze.py --year 2025 --dsn postgresql://dp05:dp05@localhost:5433/dp05_warehouse
"""

from __future__ import annotations

import argparse
import csv
import io
import logging
from pathlib import Path

from dp05_excel_parser import BRONZE_COLUMNS, parse_dp05_workbook, rows_as_dicts

log = logging.getLogger(__name__)

BRONZE_SCHEMA = "bronze"

# Typed columns; anything not listed here is TEXT.
_COLUMN_TYPES = {
    "source_row_number": "integer not null",
    "indent_level": "smallint not null",
    "survey_year": "smallint not null",
}


def copy_from_csv(cursor, sql: str, buffer: io.StringIO) -> None:
    """COPY FROM STDIN on either driver.

    Airflow 3's Postgres provider hands out psycopg 3 connections, while the
    CLI path (and older Airflow images) use psycopg2. The COPY APIs differ.
    """
    if hasattr(cursor, "copy_expert"):  # psycopg2
        cursor.copy_expert(sql, buffer)
    else:  # psycopg 3
        with cursor.copy(sql) as copy:
            copy.write(buffer.getvalue())


def copy_to_file(cursor, sql: str, fh) -> None:
    """COPY TO STDOUT on either driver, writing text to an open file."""
    if hasattr(cursor, "copy_expert"):
        cursor.copy_expert(sql, fh)
    else:
        with cursor.copy(sql) as copy:
            for chunk in copy:
                fh.write(bytes(chunk).decode("utf-8"))


def bronze_table_name(year: int) -> str:
    return f"dp05_acs1y_{year}"


def _create_table_sql(year: int) -> str:
    cols = ",\n    ".join(f"{c} {_COLUMN_TYPES.get(c, 'text')}" for c in BRONZE_COLUMNS)
    return f"""
    create schema if not exists {BRONZE_SCHEMA};
    create table if not exists {BRONZE_SCHEMA}.{bronze_table_name(year)} (
        {cols},
        ingested_at timestamptz not null default now(),
        primary key (source_row_number)
    );
    comment on table {BRONZE_SCHEMA}.{bronze_table_name(year)} is
        'Raw ACS 1-year DP05 ({year}) as exported from data.census.gov. One row per sheet row; values untouched.';
    """


def load_workbook_to_bronze(conn, workbook_path: str | Path, expected_year: int | None = None) -> int:
    """Parse `workbook_path` and replace the matching Bronze table. Returns rows loaded.

    `conn` is a psycopg2 or psycopg 3 connection. We commit on success and roll back on
    failure so the caller doesn't have to care.
    """
    rows = parse_dp05_workbook(workbook_path)
    year = rows[0].survey_year
    if expected_year is not None and year != expected_year:
        # Guards against a mis-named download (e.g. the 2024 file saved as 2025).
        raise ValueError(f"{Path(workbook_path).name} says VINTAGE={year}, expected {expected_year}")

    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=BRONZE_COLUMNS)
    writer.writerows(rows_as_dicts(rows))
    buffer.seek(0)

    table = f"{BRONZE_SCHEMA}.{bronze_table_name(year)}"
    try:
        with conn.cursor() as cur:
            cur.execute(_create_table_sql(year))
            cur.execute(f"truncate table {table}")
            copy_from_csv(
                cur,
                f"copy {table} ({', '.join(BRONZE_COLUMNS)}) from stdin with (format csv)",
                buffer,
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    log.info("Loaded %s rows into %s from %s", len(rows), table, Path(workbook_path).name)
    return len(rows)


def _cli() -> None:
    import psycopg2  # local import: Airflow workers get the driver via the provider

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dsn", required=True)
    parser.add_argument("--source-dir", default=str(Path(__file__).resolve().parents[3] / "source" / "raw"))
    parser.add_argument("--year", type=int, action="append", help="repeatable; default = every file found")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    files = sorted(Path(args.source_dir).glob("ACSDP1Y*.DP05.xlsx"))
    with psycopg2.connect(args.dsn) as conn:
        for wb in files:
            year = int(wb.name[7:11])
            if args.year and year not in args.year:
                continue
            load_workbook_to_bronze(conn, wb, expected_year=year)


if __name__ == "__main__":
    _cli()
