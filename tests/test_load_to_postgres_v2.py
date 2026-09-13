import csv
from unittest.mock import Mock

from ingestion.load_to_postgres_v2 import CSV_COLUMNS, load_file


def test_v2_load_replaces_only_its_source_slice_atomically(tmp_path):
    path = tmp_path / "trips-v2.csv"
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

    assert load_file(str(path), "trips-v2.csv", connection) == 1
    connection.commit.assert_called_once()
    statements = [call.args[0] for call in cursor.execute.call_args_list]
    assert any(statement.startswith("DELETE FROM raw_trips_v2") for statement in statements)
    assert any(statement.startswith("INSERT INTO raw_trips_v2") for statement in statements)
    assert all("DELETE FROM raw_trips WHERE" not in statement for statement in statements)
