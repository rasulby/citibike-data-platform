"""Copy one v2 source-file slice from PostgreSQL to ClickHouse."""

from __future__ import annotations

import argparse

import psycopg2

from ingestion.load_to_clickhouse import clickhouse_client
from ingestion.load_to_postgres import postgres_dsn

COLUMNS = [
    "ride_id", "rideable_type", "started_at", "ended_at", "start_station_name",
    "start_station_id", "end_station_name", "end_station_id", "start_lat", "start_lng",
    "end_lat", "end_lng", "member_casual", "_ingested_at", "_source_file",
]

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS raw_trips_v2 (
    ride_id String, rideable_type Nullable(String), started_at DateTime, ended_at DateTime,
    start_station_name Nullable(String), start_station_id Nullable(String),
    end_station_name Nullable(String), end_station_id Nullable(String),
    start_lat Nullable(Float64), start_lng Nullable(Float64),
    end_lat Nullable(Float64), end_lng Nullable(Float64), member_casual Nullable(String),
    _ingested_at DateTime, _source_file String
) ENGINE = MergeTree ORDER BY (_source_file, started_at, ride_id)
"""


def load_source(source_file_name: str, pg_connection=None, ch_client=None, batch_size: int = 50_000) -> int:
    """Replace a v2 source-file slice in ClickHouse and return its row count."""
    owns_pg, owns_ch = pg_connection is None, ch_client is None
    pg_connection = pg_connection or psycopg2.connect(postgres_dsn())
    ch_client = ch_client or clickhouse_client()
    try:
        ch_client.command(CREATE_TABLE)
        safe_source = source_file_name.replace("'", "''")
        ch_client.command(
            f"ALTER TABLE raw_trips_v2 DELETE WHERE _source_file = '{safe_source}' SETTINGS mutations_sync=2"
        )
        count = 0
        cursor = pg_connection.cursor(name="citibike_clickhouse_v2_export")
        cursor.itersize = batch_size
        cursor.execute(
            "SELECT " + ",".join(COLUMNS)
            + " FROM raw_trips_v2 WHERE _source_file = %s ORDER BY started_at, ride_id",
            (source_file_name,),
        )
        while rows := cursor.fetchmany(batch_size):
            ch_client.insert("raw_trips_v2", rows, column_names=COLUMNS)
            count += len(rows)
        cursor.close()
        if count == 0:
            raise ValueError(f"No PostgreSQL v2 rows found for {source_file_name}")
        return count
    finally:
        if owns_pg:
            pg_connection.close()
        if owns_ch:
            ch_client.close()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source-file", required=True)
    args = parser.parse_args()
    print(f"Copied {load_source(args.source_file):,} v2 rows for {args.source_file}")


if __name__ == "__main__":
    main()
