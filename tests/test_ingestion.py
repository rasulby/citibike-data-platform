import io
import zipfile
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from ingestion.download_csv import archive_name, download_month
from ingestion.download_csv_v2 import archive_name as archive_name_v2
from ingestion.load_to_postgres import CSV_COLUMNS, validate_header


def test_archive_name_and_validation():
    assert archive_name(2020, 1) == "JC-202001-citibike-tripdata.csv.zip"
    assert archive_name(2021, 1) == "JC-202101-citibike-tripdata.csv.zip"
    with pytest.raises(ValueError):
        archive_name(2021, 2)
    with pytest.raises(ValueError):
        archive_name(2020, 13)


def test_schema_boundary_is_explicit_and_non_overlapping():
    with pytest.raises(ValueError):
        archive_name_v2(2021, 1)
    assert archive_name_v2(2021, 2) == "JC-202102-citibike-tripdata.csv.zip"
    assert archive_name_v2(2026, 9) == "JC-202609-citibike-tripdata.csv.zip"


def test_download_extracts_csv_and_reuses_it(tmp_path):
    content = b",".join(name.encode() for name in CSV_COLUMNS) + b"\n"
    zipped = io.BytesIO()
    with zipfile.ZipFile(zipped, "w") as archive:
        archive.writestr("nested/JC-202001-citibike-tripdata.csv", content)
    response = Mock()
    response.__enter__ = Mock(return_value=response)
    response.__exit__ = Mock(return_value=False)
    response.raise_for_status.return_value = None
    response.iter_content.return_value = [zipped.getvalue()]
    with patch("ingestion.download_csv.requests.get", return_value=response) as get:
        result = download_month(2020, 1, tmp_path)
        assert Path(result).read_bytes() == content
        assert download_month(2020, 1, tmp_path) == result
        get.assert_called_once()


def test_validate_header_rejects_schema_drift(tmp_path):
    csv_path = tmp_path / "bad.csv"
    csv_path.write_text("unexpected,column\n1,2\n")
    with pytest.raises(ValueError, match="Unsupported CSV schema"):
        validate_header(csv_path)
