"""Exercise the real warehouse exporter and V2 session lifecycle together."""

import base64
import json

import psycopg
import pytest

from f.common_logic.dataset_importer_v2 import (
    apply_import,
    preview_import,
    stage_import,
)
from f.export.postgres_to_file.postgres_to_csv import main as export_csv
from f.export.postgres_to_file.postgres_to_geojson import main as export_geojson


def run_import(db, goal, name, contents, identity=None):
    file = {"name": name, "data": base64.b64encode(contents).decode()}
    staged = stage_import(db, file, goal, "survey")
    preview = preview_import(db, staged["import_id"], identity)
    result = apply_import(db, staged["import_id"], preview["preview_id"])
    assert result["success"]
    return preview


@pytest.mark.parametrize(
    "export, extension", [(export_csv, "csv"), (export_geojson, "geojson")]
)
@pytest.mark.parametrize("source_ids", [False, True])
def test_edit_existing_rows_without_schema_or_identity_drift(
    mock_db_dict, tmp_path, monkeypatch, source_ids, export, extension
):
    monkeypatch.setenv("DATASET_IMPORTER_DATALAKE_ROOT", str(tmp_path))
    db = mock_db_dict
    features = []
    for i, name in enumerate(["Heron", "Ibis"]):
        properties = {
            "Bird Name": name,
            # Physical columns can have the same names as SQL table aliases.
            "e": "east",
            "t": "tree",
            "note": 'first, "quoted"\nsecond 🐦',
            "response": "" if i else None,
        }
        if source_ids:
            properties.update({"_id": str(i), "source_id": "question"})
        features.append(
            {
                "type": "Feature",
                "properties": properties,
                "geometry": (
                    {"type": "MultiPoint", "coordinates": [[1, 2], [3, 4]]}
                    if i
                    else {"type": "Point", "coordinates": [i, 2]}
                ),
            }
        )
    source = json.dumps({"type": "FeatureCollection", "features": features}).encode()
    run_import(db, "create", "survey.geojson", source)

    with psycopg.connect(**db, autocommit=True) as conn:

        def snapshot():
            records = conn.execute("SELECT * FROM survey ORDER BY _id").fetchall()
            mapping = conn.execute(
                "SELECT * FROM survey__columns ORDER BY 1, 2"
            ).fetchall()
            return records, mapping

        if not source_ids:
            # Some warehouse writers store compact coordinates. Serializing the
            # same GeoJSON arrays with spaces must not produce geometry edits.
            conn.execute(
                "UPDATE survey SET g__coordinates = replace(g__coordinates, ' ', '')"
            )
        records, mapping = snapshot()
        if source_ids:
            assert ("_id", "source_id") in mapping
            assert ("source_id", "source_id_001") in mapping
        export(db, "survey", str(tmp_path))
        path = tmp_path / f"survey.{extension}"
        contents = path.read_bytes()
        preview = run_import(db, "merge", path.name, contents, ["_gc_id"])
        assert preview["unchanged"] == 2
        assert all(
            preview[k] == 0 for k in ("added", "updated", "deleted", "columns_added")
        )
        assert snapshot() == (records, mapping)

        edited = contents.replace(b"Heron", b"Egret")
        preview = run_import(db, "merge", path.name, edited, ["_gc_id"])
        assert preview["updated"] == preview["unchanged"] == 1
        assert all(preview[k] == 0 for k in ("added", "deleted", "columns_added"))
        expected = [
            tuple("Egret" if value == "Heron" else value for value in row)
            for row in records
        ]
        assert snapshot() == (expected, mapping)
        if source_ids:
            preview = run_import(db, "merge", "survey.geojson", source, ["_id"])
            assert preview["added"] == preview["columns_added"] == 0
            assert preview["updated"] == 1
            assert snapshot() == (records, mapping)


def test_nonspatial_geojson_round_trip_does_not_add_geometry(
    mock_db_dict, tmp_path, monkeypatch
):
    monkeypatch.setenv("DATASET_IMPORTER_DATALAKE_ROOT", str(tmp_path))
    db = mock_db_dict
    run_import(db, "create", "observations.csv", b"Bird Name\nHeron\n")
    export_geojson(db, "survey", str(tmp_path))
    path = tmp_path / "survey.geojson"
    plan = run_import(db, "merge", path.name, path.read_bytes(), ["_gc_id"])
    assert plan["unchanged"] == 1
    assert plan["added"] == plan["updated"] == plan["columns_added"] == 0
