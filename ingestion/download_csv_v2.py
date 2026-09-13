"""Download and extract a v2-schema Citi Bike monthly archive."""

from __future__ import annotations

import argparse
import os
import tempfile
import zipfile
from pathlib import Path

import requests

from ingestion.download_csv import DEFAULT_BASE_URL, _extract_month

SCHEMA_V2_START = (2021, 2)


def archive_name(year: int, month: int) -> str:
    if not 1 <= month <= 12:
        raise ValueError("month must be between 1 and 12")
    if (year, month) < SCHEMA_V2_START:
        raise ValueError("The v2 pipeline supports 2021-02 and later only")
    return f"JC-{year}{month:02d}-citibike-tripdata.csv.zip"


def download_month(year: int, month: int, output_dir: str | Path | None = None) -> str:
    """Download a v2 monthly archive atomically and return its extracted CSV path."""
    name = archive_name(year, month)
    destination = Path(output_dir or os.getenv("CITIBIKE_DATA_DIR", "/tmp/citibike"))
    destination.mkdir(parents=True, exist_ok=True)
    month_prefix = f"JC-{year}{month:02d}"
    csv_path = destination / f"{month_prefix}-citibike-tripdata.csv"
    if csv_path.is_file() and csv_path.stat().st_size:
        return str(csv_path)

    archive_path = destination / name
    url = f"{os.getenv('CITIBIKE_BASE_URL', DEFAULT_BASE_URL).rstrip('/')}/{name}"
    if not archive_path.is_file() or archive_path.stat().st_size == 0:
        with tempfile.NamedTemporaryFile(dir=destination, suffix=".zip", delete=False) as tmp:
            tmp_path = Path(tmp.name)
            try:
                with requests.get(url, stream=True, timeout=(15, 600)) as response:
                    response.raise_for_status()
                    for chunk in response.iter_content(chunk_size=1024 * 1024):
                        if chunk:
                            tmp.write(chunk)
                tmp.flush()
                tmp_path.replace(archive_path)
            except Exception:
                tmp_path.unlink(missing_ok=True)
                raise
    try:
        _extract_month(archive_path, month_prefix, csv_path)
    except zipfile.BadZipFile:
        archive_path.unlink(missing_ok=True)
        raise ValueError(f"Downloaded archive is not a valid ZIP: {archive_path}")
    if not csv_path.stat().st_size:
        raise ValueError(f"Downloaded CSV is empty: {csv_path}")
    return str(csv_path)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument("--month", type=int, required=True)
    parser.add_argument("--output-dir")
    args = parser.parse_args()
    print(download_month(args.year, args.month, args.output_dir))


if __name__ == "__main__":
    main()
