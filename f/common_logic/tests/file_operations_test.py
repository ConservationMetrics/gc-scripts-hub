import csv
from pathlib import Path

from f.common_logic.file_operations import save_data_to_file


def test_save_data_to_file(tmp_path: Path):
    data = {"type": "FeatureCollection", "features": [{"type": "Feature"}]}
    save_data_to_file(data=data, filename="test", storage_path=tmp_path, file_type="geojson")
    file_path = tmp_path / "test.geojson"
    assert file_path.exists()


def test_save_data_to_file__no_data(tmp_path: Path):
    data = None
    save_data_to_file(data=data, filename="test", storage_path=tmp_path, file_type="geojson")
    assert not (tmp_path / "test.geojson").exists()


def test_save_data_to_file__no_features(tmp_path: Path):
    data = {"type": "FeatureCollection", "features": []}
    save_data_to_file(data=data, filename="test", storage_path=tmp_path, file_type="geojson")
    assert not (tmp_path / "test.geojson").exists()


def test_save_data_to_file__csv(tmp_path: Path):
    data = [["col1", "col2"], ["val1", "val2"]]
    save_data_to_file(data=data, filename="test", storage_path=tmp_path, file_type="csv")
    file_path = tmp_path / "test.csv"
    assert file_path.exists()
    content = file_path.read_text()
    assert '"col1","col2"' in content


def test_save_data_to_file__csv_empty(tmp_path: Path):
    data = []
    save_data_to_file(data=data, filename="test", storage_path=tmp_path, file_type="csv")
    file_path = tmp_path / "test.csv"
    assert not file_path.exists()


def test_save_data_to_file__csv_list_of_dicts(tmp_path: Path):
    """list[dict] CSV mode: _id first, sorted rest; lists/dicts JSON-encoded;
    None becomes an empty cell (so csv_to_postgres can round-trip to NULL)."""
    data = [
        {
            "_id": "a",
            "name": "Alpha",
            "tags": ["x", "y"],
            "geo": {"type": "Point", "coordinates": [1, 2]},
        },
        {"_id": "b", "name": "Bravo"},
    ]
    save_data_to_file(data=data, filename="test", storage_path=tmp_path, file_type="csv")

    with (tmp_path / "test.csv").open() as stream:
        rows = list(csv.DictReader(stream))
    assert [r["_id"] for r in rows] == ["a", "b"]
    # _id first, remaining keys sorted alphabetically
    assert list(rows[0].keys()) == ["_id", "geo", "name", "tags"]
    # Complex values land as JSON strings
    assert rows[0]["tags"] == '["x", "y"]'
    assert rows[0]["geo"] == '{"type": "Point", "coordinates": [1, 2]}'
    # Missing key in the second row is written as empty cell
    assert rows[1]["tags"] == ""
    assert rows[1]["geo"] == ""


def test_save_data_to_file__csv_list_of_dicts_no_id(tmp_path: Path):
    """When no row has an _id key, header is just the sorted union of keys."""
    data = [{"name": "Alpha"}, {"name": "Bravo", "extra": "data"}]
    save_data_to_file(data=data, filename="test", storage_path=tmp_path, file_type="csv")

    with (tmp_path / "test.csv").open() as stream:
        rows = list(csv.DictReader(stream))
    assert list(rows[0].keys()) == ["extra", "name"]
    assert rows[0]["extra"] == ""
    assert rows[1]["extra"] == "data"
