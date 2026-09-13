"""Download and extract a legacy-schema Citi Bike monthly archive."""

from __future__ import annotations

import argparse
import os
import shutil
import tempfile
import zipfile
from pathlib import Path

import requests

DEFAULT_BASE_URL = "https://s3.amazonaws.com/tripdata"


def archive_name(year: int, month: int) -> str:
    if not 1 <= month <= 12:
        raise ValueError("month must be between 1 and 12")
    if (year, month) < (2020, 1) or (year, month) >= (2021, 2):
        raise ValueError("The legacy pipeline supports 2020-01 through 2021-01 only")
    return f"JC-{year}{month:02d}-citibike-tripdata.csv.zip"


def _append_csv(source, destination, expected_header: bytes | None) -> bytes:
    """Append a CSV stream while writing its header only once."""
    header = source.readline()
    normalized = header.lstrip(b"\xef\xbb\xbf").rstrip(b"\r\n")
    if not normalized:
        raise ValueError("A CSV inside the Citi Bike archive is empty")
    if expected_header is not None and normalized != expected_header:
        raise ValueError("CSV parts for the requested month have inconsistent schemas")
    if expected_header is None:
        destination.write(normalized + b"\n")
    shutil.copyfileobj(source, destination, length=1024 * 1024)
    return normalized


def _extract_month(archive_path: Path, prefix: str, destination: Path) -> None:
    """Extract and combine a month's direct CSVs or nested monthly ZIPs."""
    with zipfile.ZipFile(archive_path) as annual, tempfile.NamedTemporaryFile(
        dir=destination.parent, suffix=".csv", delete=False
    ) as output:
        output_path = Path(output.name)
        header = None
        matched = 0
        try:
            candidates = [
                member for member in annual.infolist()
                if not member.is_dir() and Path(member.filename).name.startswith(prefix)
                and member.filename.lower().endswith((".csv", ".zip"))
            ]
            for member in candidates:
                if member.filename.lower().endswith(".csv"):
                    with annual.open(member) as source:
                        header = _append_csv(source, output, header)
                        matched += 1
                else:
                    with tempfile.SpooledTemporaryFile(max_size=32 * 1024 * 1024) as nested_file:
                        with annual.open(member) as nested_source:
                            shutil.copyfileobj(nested_source, nested_file, length=1024 * 1024)
                        nested_file.seek(0)
                        with zipfile.ZipFile(nested_file) as nested:
                            csv_members = [m for m in nested.infolist() if not m.is_dir() and m.filename.lower().endswith(".csv")]
                            for csv_member in csv_members:
                                with nested.open(csv_member) as source:
                                    header = _append_csv(source, output, header)
                                    matched += 1
            if matched == 0:
                raise ValueError(f"No CSV files matching {prefix} were found in {archive_path.name}")
            output.flush()
            output_path.replace(destination)
        except Exception:
            output_path.unlink(missing_ok=True)
            raise


def download_month(year: int, month: int, output_dir: str | Path | None = None) -> str:
    """Download a monthly archive, safely extract its CSV, and return the CSV path."""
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
        # A truncated cached download must not poison all subsequent retries.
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
