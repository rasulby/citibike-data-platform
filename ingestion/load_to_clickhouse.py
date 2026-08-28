"""Copy one source file from PostgreSQL raw storage to ClickHouse."""

from __future__ import annotations

import argparse
import os

import clickhouse_connect
import psycopg2

from ingestion.load_to_postgres import postgres_dsn

COLUMNS = [
    "tripduration", "starttime", "stoptime", "start_station_id", "start_station_name",
    "start_station_latitude", "start_station_longitude", "end_station_id", "end_station_name",
    "end_station_latitude", "end_station_longitude", "bikeid", "usertype", "birth_year",
    "gender", "_ingested_at", "_source_file",
]

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS raw_trips (
    tripduration Nullable(Int32), starttime DateTime, stoptime DateTime,
    start_station_id Nullable(String), start_station_name Nullable(String),
    start_station_latitude Nullable(Decimal64(8)), start_station_longitude Nullable(Decimal64(8)),
    end_station_id Nullable(String), end_station_name Nullable(String),
    end_station_latitude Nullable(Decimal64(8)), end_station_longitude Nullable(Decimal64(8)),
    bikeid Nullable(String), usertype Nullable(String), birth_year Nullable(Int32), gender Nullable(Int8),
    _ingested_at DateTime, _source_file String
) ENGINE = MergeTree ORDER BY (_source_file, starttime)
"""


def clickhouse_client():
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"), port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "default"), password=os.getenv("CLICKHOUSE_PASSWORD", ""),
        database=os.getenv("CLICKHOUSE_DB", "citibike_curated"),
    )


def load_source(source_file_name: str, pg_connection=None, ch_client=None, batch_size: int = 50_000) -> int:
    """Replace a source-file partition in ClickHouse and return its row count."""
    owns_pg, owns_ch = pg_connection is None, ch_client is None
    pg_connection = pg_connection or psycopg2.connect(postgres_dsn())
    ch_client = ch_client or clickhouse_client()
    try:
        ch_client.command(CREATE_TABLE)
        # Mutations are synchronous so a rerun cannot overlap old and replacement rows.
        safe_source = source_file_name.replace("'", "''")
        ch_client.command(f"ALTER TABLE raw_trips DELETE WHERE _source_file = '{safe_source}' SETTINGS mutations_sync=2")
        count = 0
        cursor = pg_connection.cursor(name="citibike_clickhouse_export")
        cursor.itersize = batch_size
        cursor.execute(
            "SELECT " + ",".join(COLUMNS) + " FROM raw_trips WHERE _source_file = %s ORDER BY starttime",
            (source_file_name,),
        )
        while rows := cursor.fetchmany(batch_size):
            ch_client.insert("raw_trips", rows, column_names=COLUMNS)
            count += len(rows)
        cursor.close()
        if count == 0:
            raise ValueError(f"No PostgreSQL rows found for {source_file_name}")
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
    print(f"Copied {load_source(args.source_file):,} rows for {args.source_file}")


if __name__ == "__main__":
    main()
