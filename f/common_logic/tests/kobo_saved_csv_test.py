"""Re-upload the connector's flattened CSV representation through V2."""

import base64
import csv

import psycopg

from f.common_logic import dataset_importer_v2 as importer
from f.common_logic.file_operations import save_data_to_file
from f.common_logic.ingest import ingest


def test_reimport_saved_kobo_csv(mock_db_connection, tmp_path, monkeypatch):
    monkeypatch.setenv("DATASET_IMPORTER_DATALAKE_ROOT", str(tmp_path / "uploads"))
    data = [
        {
            "_id": 41,
            "source_id": "question",
            "meta/rootUuid": "root",
            "g__coordinates": [2.0, 1.0],
            "g__type": "Point",
            "data_source": "KoboToolbox",
        },
        {"_id": 42, "data_source": "KoboToolbox"},
    ]
    save_data_to_file(data, "survey", tmp_path, "csv")
    path = tmp_path / "survey.csv"
    with path.open() as stream:
        rows = [
            {k: v or None for k, v in row.items()} for row in csv.DictReader(stream)
        ]
    db = mock_db_connection
    ingest(db, "survey", rows, identity_fields=["_id"])

    file = {"name": path.name, "data": base64.b64encode(path.read_bytes()).decode()}
    staged = importer.stage_import(db, file, "merge", "survey")
    assert "_id" in staged["eligible_identity_fields"]
    assert staged["source_mapping"]["meta/rootUuid"] == "rootUuid__meta"
    key = staged["import_id"]
    review = importer.preview_import(db, key, ["_id"])
    assert review["unchanged"] == 2
    importer.apply_import(db, key, review["preview_id"])
    with psycopg.connect(db) as conn:
        assert conn.execute(
            "SELECT source_id, source_id_001 FROM survey ORDER BY source_id"
        ).fetchall() == [("41", "question"), ("42", None)]
