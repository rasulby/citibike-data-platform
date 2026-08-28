import csv
from unittest.mock import Mock

from ingestion.load_to_postgres import CSV_COLUMNS, load_file


def test_load_file_replaces_source_atomically(tmp_path):
    path = tmp_path / "trips.csv"
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        writer.writerow({name: "1" for name in CSV_COLUMNS})
    cursor = Mock()
    cursor.fetchone.return_value = (1,)
    cursor.__enter__ = Mock(return_value=cursor)
    cursor.__exit__ = Mock(return_value=False)
    connection = Mock()
    connection.cursor.return_value = cursor

    assert load_file(str(path), "trips.csv", connection) == 1
    assert connection.commit.call_count == 1
    statements = [call.args[0] for call in cursor.execute.call_args_list]
    assert any(statement.startswith("DELETE FROM raw_trips") for statement in statements)
    assert any(statement.startswith("INSERT INTO raw_trips") for statement in statements)
