"""Validate a legacy Citi Bike CSV and atomically load it into PostgreSQL."""

from __future__ import annotations

import argparse
import csv
import os
import tempfile
from pathlib import Path

import psycopg2

CSV_COLUMNS = {
    "tripduration": "tripduration", "starttime": "starttime", "stoptime": "stoptime",
    "start station id": "start_station_id", "start station name": "start_station_name",
    "start station latitude": "start_station_latitude", "start station longitude": "start_station_longitude",
    "end station id": "end_station_id", "end station name": "end_station_name",
    "end station latitude": "end_station_latitude", "end station longitude": "end_station_longitude",
    "bikeid": "bikeid", "usertype": "usertype", "birth year": "birth_year", "gender": "gender",
}


def postgres_dsn() -> str:
    return os.getenv("POSTGRES_DSN") or (
        f"host={os.getenv('POSTGRES_HOST', 'localhost')} port={os.getenv('POSTGRES_PORT', '5432')} "
        f"dbname={os.getenv('POSTGRES_DB', 'citibike_raw')} user={os.getenv('POSTGRES_USER', 'citibike_user')} "
        f"password={os.getenv('POSTGRES_PASSWORD', '')}"
    )


def validate_header(path: Path) -> None:
    with path.open(newline="", encoding="utf-8-sig") as stream:
        header = next(csv.reader(stream), None)
    if not header:
        raise ValueError(f"CSV is empty: {path}")
    missing, unexpected = set(CSV_COLUMNS) - set(header), set(header) - set(CSV_COLUMNS)
    if missing or unexpected:
        raise ValueError(f"Unsupported CSV schema; missing={sorted(missing)}, unexpected={sorted(unexpected)}")


def _canonical_csv(path: Path):
    # Spool large monthly files to disk instead of retaining millions of rows in RAM.
    output = tempfile.SpooledTemporaryFile(mode="w+", max_size=8 * 1024 * 1024, newline="")
    with path.open(newline="", encoding="utf-8-sig") as stream:
        reader = csv.DictReader(stream)
        writer = csv.writer(output)
        writer.writerow(CSV_COLUMNS.values())
        for row in reader:
            writer.writerow([row[source] for source in CSV_COLUMNS])
    output.seek(0)
    return output


def load_file(local_csv_path: str, source_file_name: str, connection=None) -> int:
    """Atomically replace all raw rows belonging to ``source_file_name``."""
    path = Path(local_csv_path)
    if not path.is_file() or path.stat().st_size == 0:
        raise ValueError(f"CSV does not exist or is empty: {path}")
    validate_header(path)
    owns_connection = connection is None
    connection = connection or psycopg2.connect(postgres_dsn())
    columns = list(CSV_COLUMNS.values())
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                "CREATE TEMP TABLE incoming_trips ON COMMIT DROP AS SELECT "
                + ",".join(columns) + " FROM raw_trips WITH NO DATA"
            )
            canonical = _canonical_csv(path)
            try:
                cursor.copy_expert(
                    "COPY incoming_trips (" + ",".join(columns) + ") FROM STDIN WITH (FORMAT CSV, HEADER TRUE, NULL '')",
                    canonical,
                )
            finally:
                canonical.close()
            cursor.execute("SELECT count(*) FROM incoming_trips")
            count = cursor.fetchone()[0]
            if count == 0:
                raise ValueError(f"CSV contains no data rows: {path}")
            cursor.execute("DELETE FROM raw_trips WHERE _source_file = %s", (source_file_name,))
            cursor.execute(
                "INSERT INTO raw_trips (" + ",".join(columns) + ", _source_file) SELECT "
                + ",".join(columns) + ", %s FROM incoming_trips", (source_file_name,),
            )
        connection.commit()
        return count
    except Exception:
        connection.rollback()
        raise
    finally:
        if owns_connection:
            connection.close()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--csv", required=True)
    parser.add_argument("--source-file")
    args = parser.parse_args()
    source = args.source_file or Path(args.csv).name
    print(f"Loaded {load_file(args.csv, source):,} rows from {source}")


if __name__ == "__main__":
    main()
