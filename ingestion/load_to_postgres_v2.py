"""Validate and atomically load v2 Citi Bike CSV data into PostgreSQL."""

from __future__ import annotations

import argparse
import csv
import tempfile
from pathlib import Path

import psycopg2

from ingestion.load_to_postgres import postgres_dsn

CSV_COLUMNS = {
    "ride_id": "ride_id",
    "rideable_type": "rideable_type",
    "started_at": "started_at",
    "ended_at": "ended_at",
    "start_station_name": "start_station_name",
    "start_station_id": "start_station_id",
    "end_station_name": "end_station_name",
    "end_station_id": "end_station_id",
    "start_lat": "start_lat",
    "start_lng": "start_lng",
    "end_lat": "end_lat",
    "end_lng": "end_lng",
    "member_casual": "member_casual",
}


def validate_header(path: Path) -> None:
    with path.open(newline="", encoding="utf-8-sig") as stream:
        header = next(csv.reader(stream), None)
    if not header:
        raise ValueError(f"CSV is empty: {path}")
    missing = set(CSV_COLUMNS) - set(header)
    unexpected = set(header) - set(CSV_COLUMNS)
    if missing or unexpected:
        raise ValueError(f"Unsupported v2 CSV schema; missing={sorted(missing)}, unexpected={sorted(unexpected)}")


def _canonical_csv(path: Path):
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
    """Atomically replace one source-file slice in the v2 raw table."""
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
                "CREATE TEMP TABLE incoming_trips_v2 ON COMMIT DROP AS SELECT "
                + ",".join(columns) + " FROM raw_trips_v2 WITH NO DATA"
            )
            canonical = _canonical_csv(path)
            try:
                cursor.copy_expert(
                    "COPY incoming_trips_v2 (" + ",".join(columns)
                    + ") FROM STDIN WITH (FORMAT CSV, HEADER TRUE, NULL '')",
                    canonical,
                )
            finally:
                canonical.close()
            cursor.execute("SELECT count(*) FROM incoming_trips_v2")
            count = cursor.fetchone()[0]
            if count == 0:
                raise ValueError(f"CSV contains no data rows: {path}")
            cursor.execute("DELETE FROM raw_trips_v2 WHERE _source_file = %s", (source_file_name,))
            cursor.execute(
                "INSERT INTO raw_trips_v2 (" + ",".join(columns) + ", _source_file) SELECT "
                + ",".join(columns) + ", %s FROM incoming_trips_v2",
                (source_file_name,),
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
    print(f"Loaded {load_file(args.csv, source):,} v2 rows from {source}")


if __name__ == "__main__":
    main()
