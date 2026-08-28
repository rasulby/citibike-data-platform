"""Download and extract a monthly Citi Bike trip-data archive."""

from __future__ import annotations

import argparse
import os
import tempfile
import zipfile
from pathlib import Path

import requests

DEFAULT_BASE_URL = "https://s3.amazonaws.com/tripdata"


def archive_name(year: int, month: int) -> str:
    if year != 2020:
        raise ValueError("This pipeline currently supports the stable 2020 Citi Bike schema only")
    if not 1 <= month <= 12:
        raise ValueError("month must be between 1 and 12")
    return f"{year}{month:02d}-citibike-tripdata.csv.zip"


def download_month(year: int, month: int, output_dir: str | Path | None = None) -> str:
    """Download a monthly archive, safely extract its CSV, and return the CSV path."""
    name = archive_name(year, month)
    destination = Path(output_dir or os.getenv("CITIBIKE_DATA_DIR", "/tmp/citibike"))
    destination.mkdir(parents=True, exist_ok=True)
    csv_path = destination / name.removesuffix(".zip")
    if csv_path.is_file() and csv_path.stat().st_size:
        return str(csv_path)

    url = f"{os.getenv('CITIBIKE_BASE_URL', DEFAULT_BASE_URL).rstrip('/')}/{name}"
    with tempfile.NamedTemporaryFile(dir=destination, suffix=".zip", delete=False) as tmp:
        tmp_path = Path(tmp.name)
        try:
            with requests.get(url, stream=True, timeout=(15, 180)) as response:
                response.raise_for_status()
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    if chunk:
                        tmp.write(chunk)
            tmp.flush()
            with zipfile.ZipFile(tmp_path) as archive:
                members = [m for m in archive.infolist() if not m.is_dir() and m.filename.lower().endswith(".csv")]
                if len(members) != 1:
                    raise ValueError(f"Expected exactly one CSV in {name}, found {len(members)}")
                with archive.open(members[0]) as source, tempfile.NamedTemporaryFile(
                    dir=destination, suffix=".csv", delete=False
                ) as extracted:
                    extracted_path = Path(extracted.name)
                    while chunk := source.read(1024 * 1024):
                        extracted.write(chunk)
                extracted_path.replace(csv_path)
        finally:
            tmp_path.unlink(missing_ok=True)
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
