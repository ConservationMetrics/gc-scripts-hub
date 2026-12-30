"""Exercise scheduled writes against disposable warehouses shared with V2."""

import base64

import psycopg
import pytest

from f.common_logic import dataset_importer_v2 as importer
from f.common_logic.ingest import ImportValidationError, ingest


@pytest.fixture
def db(mock_db_connection, tmp_path, monkeypatch):
    monkeypatch.setenv("DATASET_IMPORTER_DATALAKE_ROOT", str(tmp_path))
    return mock_db_connection


def upload(db, goal, csv, identity=None):
    file = {"name": "records.csv", "data": base64.b64encode(csv.encode()).decode()}
    staged = importer.stage_import(db, file, goal, "records")
    key = staged["import_id"]
    preview = importer.preview_import(db, key, identity)
    importer.apply_import(db, key, preview["preview_id"])
    return preview


def merge(db, rows, **kwargs):
    return ingest(db, "records", rows, identity_fields=["external_id"], **kwargs)


def test_legacy_partial_mapping_then_interleaved_writes(db):
    with psycopg.connect(db) as conn:
        conn.execute("""
            CREATE TABLE records (_id text PRIMARY KEY, code text, note text, custom text);
            INSERT INTO records VALUES ('old','A','first','manual');
            CREATE TABLE records__columns (original_column text, sql_column text);
            INSERT INTO records__columns VALUES ('external_id','code')
        """)
    upload(db, "merge", "external_id,note\nA,second\nB,early\n", ["external_id"])
    upload(db, "append", "custom\nindependent\n")
    rows = [
        {"external_id": "A"},
        {"external_id": "B", "note": None},
        {"external_id": "C", "note": ""},
    ]
    assert merge(db, rows) == {
        "added": 1,
        "updated": 1,
        "unchanged": 2,
        "deleted": 0,
        "columns_added": 0,
        "final_count": 4,
    }
    assert merge(db, rows)["unchanged"] == 4
    with psycopg.connect(db) as conn:
        assert conn.execute(
            "SELECT code,note,custom FROM records ORDER BY code"
        ).fetchall() == [
            ("A", "second", "manual"),
            ("B", None, None),
            ("C", "", None),
            (None, None, "independent"),
        ]
        assert conn.execute("SELECT _id FROM records WHERE code='A'").fetchone() == (
            "old",
        )


def test_v2_created_then_script_then_v2_with_colliding_names(db):
    upload(db, "create", "_id,source_id\n7,custom\n")
    with psycopg.connect(db) as conn:
        key = conn.execute("SELECT _id FROM records").fetchone()
    rows = [{"_id": "7", "source_id": "edited"}, {"_id": "8"}]
    result = ingest(db, "records", rows, identity_fields=["_id"])
    assert (result["added"], result["updated"]) == (1, 1)
    result = upload(db, "merge", "_id,source_id\n7,edited\n8,\n", ["_id"])
    assert result["unchanged"] == 2
    with psycopg.connect(db) as conn:
        assert (
            conn.execute("SELECT _id FROM records WHERE source_id='7'").fetchone()
            == key
        )


def test_script_first_run_checks_identity_without_upload_schema_or_column_limit(db):
    for rows in [[{"external_id": " "}], [{"external_id": "A"}] * 2]:
        with pytest.raises(ImportValidationError):
            merge(db, rows)
    rows = [{"external_id": "A", **{f"field{i}": i for i in range(151)}}]
    assert merge(db, rows)["added"] == 1
    assert merge(db, rows)["unchanged"] == 1
    with psycopg.connect(db) as conn:
        assert conn.execute(
            "SELECT to_regnamespace('dataset_importer_v2')"
        ).fetchone() == (None,)
        assert conn.execute(
            "SELECT count(*) FROM pg_class WHERE relname='ingest_rows'"
        ).fetchone() == (0,)


def test_failure_rolls_back_schema_mapping_and_update(db):
    merge(db, [{"external_id": "A", "note": "old"}])
    with psycopg.connect(db) as conn:
        conn.execute("ALTER TABLE records ADD CHECK (note <> 'invalid')")
    with pytest.raises(psycopg.errors.CheckViolation):
        merge(
            db,
            [
                {"external_id": "A", "note": "edit", "added": "x"},
                {"external_id": "B", "note": "invalid"},
            ],
        )
    with psycopg.connect(db) as conn:
        assert conn.execute("SELECT note FROM records").fetchall() == [("old",)]
        assert not conn.execute(
            "SELECT 1 FROM records__columns WHERE original_column='added'"
        ).fetchone()
        assert not conn.execute(
            "SELECT 1 FROM information_schema.columns WHERE table_name='records' AND column_name='added'"
        ).fetchone()


def test_only_explicit_nonempty_sync_can_delete(db):
    merge(db, [{"external_id": "A", "note": "old"}, {"external_id": "B"}])
    assert merge(db, [])["unchanged"] == 2
    rows = [{"external_id": "A", "note": "new"}]
    assert merge(db, rows, update_policy="existing")["unchanged"] == 2
    with pytest.raises(ImportValidationError):
        merge(db, [], strategy="sync")
    result = merge(db, rows, strategy="sync")
    assert (result["updated"], result["deleted"], result["final_count"]) == (1, 1, 1)


def test_manual_append_cannot_claim_unmapped_uploaded_id_column(db):
    upload(db, "create", "_id,note\n7,first\n")
    upload(db, "append", "source_id\nmanual\n")
    counts = ingest(
        db, "records", [{"_id": "7", "note": "edited"}], identity_fields=["_id"]
    )
    assert (counts["updated"], counts["final_count"]) == (1, 2)
    with psycopg.connect(db) as conn:
        assert conn.execute(
            "SELECT source_id, source_id_001 FROM records ORDER BY source_id"
        ).fetchall() == [("7", None), (None, "manual")]


def test_respects_pending_create_reservation(db):
    file = {
        "name": "records.csv",
        "data": base64.b64encode(b"external_id\nA\n").decode(),
    }
    importer.stage_import(db, file, "create", "records")
    with pytest.raises(ImportValidationError, match="reserved"):
        merge(db, [{"external_id": "A"}])


def test_existing_tables_cannot_share_a_truncated_mapping_name(db):
    prefix = "a" * 54
    with psycopg.connect(db) as conn:
        for suffix in ("one", "two"):
            conn.execute(f"CREATE TABLE {prefix}{suffix} (_id text PRIMARY KEY)")
    with pytest.raises(ImportValidationError, match="reserved"):
        ingest(db, prefix + "one", [{"field": "value"}], strategy="append")


def test_preserves_exact_connector_destination(db):
    rows = [{"external_id": "A"}]
    for added in (1, 0):
        result = ingest(db, "survey-2026", rows, identity_fields=["external_id"])
        assert result["added"] == added
