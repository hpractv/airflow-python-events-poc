import csv
import pytest
from unittest.mock import MagicMock
from population.import_processor import compute_person_key, load_csv, diff_population


def test_compute_person_key_stable():
    row = {"firstName": "Alice", "lastName": "Smith", "zipCode": "12345", "streetAddress": "123 Main St"}
    k1 = compute_person_key(row)
    k2 = compute_person_key(row)
    assert k1 == k2
    assert len(k1) == 64


def test_compute_person_key_case_insensitive():
    row1 = {"firstName": "alice", "lastName": "smith", "zipCode": "12345", "streetAddress": "123 main st"}
    row2 = {"firstName": "Alice", "lastName": "Smith", "zipCode": "12345", "streetAddress": "123 Main St"}
    assert compute_person_key(row1) == compute_person_key(row2)


def test_compute_person_key_different_inputs():
    row1 = {"firstName": "Alice", "lastName": "Smith", "zipCode": "12345", "streetAddress": "123 Main St"}
    row2 = {"firstName": "Bob", "lastName": "Jones", "zipCode": "99999", "streetAddress": "456 Elm Ave"}
    assert compute_person_key(row1) != compute_person_key(row2)


def _write_csv(rows, path):
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)


def test_load_csv_valid(tmp_path):
    rows = [{"firstName": "A", "lastName": "B", "zipCode": "1", "streetAddress": "x",
             "city": "c", "state": "s", "number": "n", "gender": "g", "middleName": "m"}]
    path = tmp_path / "valid.csv"
    _write_csv(rows, path)
    loaded = load_csv(str(path))
    assert len(loaded) == 1
    assert loaded[0]["firstName"] == "A"


def test_load_csv_missing_header(tmp_path):
    rows = [{"firstName": "A"}]
    path = tmp_path / "missing.csv"
    _write_csv(rows, path)
    with pytest.raises(ValueError, match="missing"):
        load_csv(str(path))


def test_diff_population_add():
    conn = MagicMock()
    mock_result = MagicMock()
    mock_result.__iter__.return_value = iter([])
    conn.execute.return_value = mock_result

    rows = [{"firstName": "Alice", "lastName": "Smith", "zipCode": "12345",
             "streetAddress": "123 Main", "city": "X", "state": "Y", "number": "1", "gender": "F"}]

    ops = diff_population(rows, conn)
    assert len(ops) == 1
    assert ops[0]["operation"] == "add"


def test_diff_population_update():
    conn = MagicMock()
    row = {"firstName": "Alice", "lastName": "Smith", "zipCode": "12345",
           "streetAddress": "123 Main", "city": "X", "state": "Y", "number": "1", "gender": "F"}
    key = compute_person_key(row)

    existing_row = MagicMock()
    existing_row.person_key = key
    existing_row._mapping = {"person_key": key, "first_name": "Alice"}

    mock_result = MagicMock()
    mock_result.__iter__.return_value = iter([existing_row])
    conn.execute.return_value = mock_result

    ops = diff_population([row], conn)
    assert len(ops) == 1
    assert ops[0]["operation"] == "update"


def test_diff_population_explicit_delete():
    conn = MagicMock()
    row = {"firstName": "Alice", "lastName": "Smith", "zipCode": "12345",
           "streetAddress": "123 Main", "city": "X", "state": "Y", "number": "1", "gender": "F",
           "operation": "delete"}
    key = compute_person_key(row)

    existing_row = MagicMock()
    existing_row.person_key = key
    existing_row._mapping = {"person_key": key, "first_name": "Alice"}

    mock_result = MagicMock()
    mock_result.__iter__.return_value = iter([existing_row])
    conn.execute.return_value = mock_result

    ops = diff_population([row], conn)
    assert len(ops) == 1
    assert ops[0]["operation"] == "delete"


def test_diff_population_explicit_delete_missing_row():
    conn = MagicMock()
    mock_result = MagicMock()
    mock_result.__iter__.return_value = iter([])
    conn.execute.return_value = mock_result

    row = {"firstName": "Alice", "lastName": "Smith", "zipCode": "12345",
           "streetAddress": "123 Main", "city": "X", "state": "Y", "number": "1", "gender": "F",
           "operation": "delete"}

    ops = diff_population([row], conn)
    assert len(ops) == 1
    assert ops[0]["operation"] == "delete"
    assert ops[0]["before"] is None
    assert ops[0]["after"] is None
