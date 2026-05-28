import csv
import pytest
from unittest.mock import MagicMock
from population.import_processor import (
    compute_person_key,
    load_csv,
    diff_population,
    person_record_changed,
    _row_to_db,
)


def test_compute_person_key_from_id():
    row = {"id": "person-001", "firstName": "Alice", "lastName": "Smith"}
    assert compute_person_key(row) == "person-001"


def test_compute_person_key_strips_whitespace():
    row = {"id": "  person-002  ", "firstName": "Bob"}
    assert compute_person_key(row) == "person-002"


def test_compute_person_key_missing_id():
    row = {"firstName": "Alice", "lastName": "Smith"}
    with pytest.raises(ValueError, match="missing id"):
        compute_person_key(row)


def test_compute_person_key_different_ids():
    row1 = {"id": "a", "firstName": "Alice", "lastName": "Smith"}
    row2 = {"id": "b", "firstName": "Alice", "lastName": "Smith"}
    assert compute_person_key(row1) != compute_person_key(row2)


def _write_csv(rows, path):
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)


def test_load_csv_valid(tmp_path):
    rows = [{
        "id": "csv-1",
        "firstName": "A", "lastName": "B", "zipCode": "1", "streetAddress": "x",
        "city": "c", "state": "s", "number": "n", "gender": "g", "middleName": "m",
    }]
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

    rows = [{
        "id": "new-1",
        "firstName": "Alice", "lastName": "Smith", "zipCode": "12345",
        "streetAddress": "123 Main", "city": "X", "state": "Y", "number": "1", "gender": "F",
    }]

    ops, skipped = diff_population(rows, conn)
    assert len(ops) == 1
    assert skipped == 0
    assert ops[0]["operation"] == "add"
    assert ops[0]["person_key"] == "new-1"


def _sample_row(**overrides):
    row = {
        "id": "existing-1",
        "firstName": "Alice",
        "middleName": "M",
        "lastName": "Smith",
        "zipCode": "12345",
        "streetAddress": "123 Main",
        "city": "X",
        "state": "Y",
        "number": "1",
        "gender": "F",
        "age": "30",
    }
    row.update(overrides)
    return row


def test_person_record_changed_detects_difference():
    existing = _row_to_db(_sample_row())
    after = _row_to_db(_sample_row(firstName="Alicia"))
    assert person_record_changed(existing, after)


def test_person_record_changed_unchanged():
    existing = _row_to_db(_sample_row())
    after = _row_to_db(_sample_row())
    assert not person_record_changed(existing, after)


def test_diff_population_update_when_values_change():
    conn = MagicMock()
    row = _sample_row(firstName="Alicia")
    key = compute_person_key(row)
    existing = _row_to_db(_sample_row())
    existing["person_key"] = key

    existing_row = MagicMock()
    existing_row.person_key = key
    existing_row._mapping = existing

    mock_result = MagicMock()
    mock_result.__iter__.return_value = iter([existing_row])
    conn.execute.return_value = mock_result

    ops, skipped = diff_population([row], conn)
    assert len(ops) == 1
    assert skipped == 0
    assert ops[0]["operation"] == "update"


def test_diff_population_skips_unchanged_existing_row():
    conn = MagicMock()
    row = _sample_row()
    key = compute_person_key(row)
    existing = _row_to_db(row)
    existing["person_key"] = key

    existing_row = MagicMock()
    existing_row.person_key = key
    existing_row._mapping = existing

    mock_result = MagicMock()
    mock_result.__iter__.return_value = iter([existing_row])
    conn.execute.return_value = mock_result

    ops, skipped = diff_population([row], conn)
    assert ops == []
    assert skipped == 1


def test_diff_population_update_when_name_changes():
    """Same id with changed name/address is an update, not a new person."""
    conn = MagicMock()
    key = "stable-id"
    existing_row = MagicMock()
    existing_row.person_key = key
    existing_row._mapping = {
        "person_key": key,
        "id": key,
        "first_name": "Alice",
        "last_name": "Smith",
        "street_address": "123 Main",
    }

    mock_result = MagicMock()
    mock_result.__iter__.return_value = iter([existing_row])
    conn.execute.return_value = mock_result

    row = {
        "id": key,
        "firstName": "Alicia", "lastName": "Smith", "zipCode": "99999",
        "streetAddress": "456 Oak", "city": "X", "state": "Y", "number": "1", "gender": "F",
    }

    ops, skipped = diff_population([row], conn)
    assert skipped == 0
    assert ops[0]["operation"] == "update"


def test_diff_population_explicit_delete():
    conn = MagicMock()
    row = {
        "id": "del-1",
        "firstName": "Alice", "lastName": "Smith", "zipCode": "12345",
        "streetAddress": "123 Main", "city": "X", "state": "Y", "number": "1", "gender": "F",
        "operation": "delete",
    }
    key = compute_person_key(row)

    existing_row = MagicMock()
    existing_row.person_key = key
    existing_row._mapping = {"person_key": key, "id": key, "first_name": "Alice"}

    mock_result = MagicMock()
    mock_result.__iter__.return_value = iter([existing_row])
    conn.execute.return_value = mock_result

    ops, skipped = diff_population([row], conn)
    assert len(ops) == 1
    assert skipped == 0
    assert ops[0]["operation"] == "delete"


def test_diff_population_explicit_delete_missing_row():
    conn = MagicMock()
    mock_result = MagicMock()
    mock_result.__iter__.return_value = iter([])
    conn.execute.return_value = mock_result

    row = {
        "id": "del-missing",
        "firstName": "Alice", "lastName": "Smith", "zipCode": "12345",
        "streetAddress": "123 Main", "city": "X", "state": "Y", "number": "1", "gender": "F",
        "operation": "delete",
    }

    ops, skipped = diff_population([row], conn)
    assert len(ops) == 1
    assert skipped == 0
    assert ops[0]["operation"] == "delete"
    assert ops[0]["before"] is None
    assert ops[0]["after"] is None
