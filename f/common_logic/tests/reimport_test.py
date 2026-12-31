"""Reimport reads editable CSV by warehouse key without creating rows or columns."""

import base64

import psycopg
import pytest

from f.common_logic.dataset_importer_v2 import (
    ImportValidationError,
    apply_import,
    preview_import,
    stage_import,
)


@pytest.fixture
def db(mock_db_connection, tmp_path, monkeypatch):
    monkeypatch.setenv("DATASET_IMPORTER_DATALAKE_ROOT", str(tmp_path))
    with psycopg.connect(mock_db_connection) as conn:
        conn.execute(
            """CREATE TABLE records (_id text primary key, note text, source_id text,
                                    g__type text, g__coordinates text);
               INSERT INTO records VALUES ('A', 'old', '11', 'Point', '[1,2]'),
                                          ('B', 'manual', NULL, NULL, NULL)"""
        )
    return mock_db_connection


def stage(db, csv, name="edits.csv", table="records"):
    upload = {"name": name, "data": base64.b64encode(csv.encode()).decode()}
    return stage_import(db, upload, "reimport", table)


def test_update_existing_subset_only(db):
    staged = stage(
        db, 'note,_gc_id,g__type,g__coordinates\n"multi\nline",A,Point,"[1,2]"'
    )
    assert staged["eligible_identity_fields"] == ["_gc_id"]
    assert staged["source_mapping"]["_gc_id"] == "_id"
    job = staged["import_id"]
    for fields, policy in [(["note"], "imported"), (["_gc_id"], "existing")]:
        with pytest.raises(ImportValidationError, match="_gc_id"):
            preview_import(db, job, fields, policy)
    plan = preview_import(db, job)
    assert plan["identity_fields"] == ["_gc_id"]
    assert plan["added"] == plan["deleted"] == plan["columns_added"] == 0
    assert plan["updated"] == plan["unchanged"] == 1
    apply_import(db, job, plan["preview_id"])
    apply_import(db, job, plan["preview_id"])
    with psycopg.connect(db) as conn:
        assert conn.execute("SELECT * FROM records ORDER BY _id").fetchall() == [
            ("A", "multi\nline", "11", "Point", "[1,2]"),
            ("B", "manual", None, None, None),
        ]
        assert conn.execute(
            "SELECT to_regclass('public.records__columns')"
        ).fetchone() == (None,)


@pytest.mark.parametrize(
    "contents, error",
    [
        ("_id,note\nA,old", "_gc_id"),
        ("_gc_id,_id\nA,B", "existing columns"),
        ("_gc_id,_gc_id\nA,B", "duplicate"),
        ("_gc_id,Note\nA,new", "existing columns"),
        ("_gc_id,note\nA,private,extra", "Invalid editable CSV"),
        ("_gc_id,note\nA", "Invalid editable CSV"),
        ("_gc_id,g__type\nA,Point", "geometry"),
        ("_gc_id,note\nA,old\n\\.\nB,new", "Invalid editable CSV"),
    ],
)
def test_bad_edits_fail_before_staging(db, contents, error):
    with pytest.raises(ImportValidationError, match=error) as exc:
        stage(db, contents)
    assert "private" not in str(exc.value)


@pytest.mark.parametrize(
    "rows, error",
    [
        ("A,change\nmissing,new", "unknown _gc_id"),
        ("A,change\nA,again", "Duplicate"),
        (" ,note", "Incomplete"),
        (",note", "Incomplete"),
    ],
)
def test_invalid_ids_rejected_as_one_batch(db, rows, error):
    job = stage(db, "_gc_id,note\n" + rows)["import_id"]
    with pytest.raises(ImportValidationError, match=error):
        preview_import(db, job, ["_gc_id"])
    with psycopg.connect(db) as conn:
        assert conn.execute(
            "SELECT _id, note FROM records ORDER BY _id"
        ).fetchall() == [("A", "old"), ("B", "manual")]


def test_stale_preview_and_changed_schema(db):
    job = stage(db, "_gc_id,note\nA,new")["import_id"]
    plan = preview_import(db, job)
    with psycopg.connect(db) as conn:
        conn.execute("ALTER TABLE records DROP COLUMN note")
    with pytest.raises(ImportValidationError, match="changed"):
        apply_import(db, job, plan["preview_id"])
    with pytest.raises(ImportValidationError, match="changed"):
        preview_import(db, job)


def test_unsupported_format_name_and_colliding_field(db):
    edits = "_gc_id,note\nA,new"
    with pytest.raises(ImportValidationError, match="CSV"):
        stage(db, edits, name="edits.json")
    with pytest.raises(ImportValidationError, match="exact dataset"):
        stage(db, edits, table="Records")
    with psycopg.connect(db) as conn:
        conn.execute("ALTER TABLE records ADD COLUMN _gc_id TEXT")
    with pytest.raises(ImportValidationError, match="already has a column"):
        stage(db, edits)


def test_preserve_existing_geojson_and_validate_geometry_edits(db):
    with psycopg.connect(db) as conn:
        conn.execute(
            """UPDATE records SET g__type='MultiPoint', g__coordinates='[[1,2],[3,4]]'
               WHERE _id='A'"""
        )
    header = "_gc_id,g__type,g__coordinates\n"
    job = stage(db, header + 'A,MultiPoint,"[[1,2],[3,4]]"')["import_id"]
    assert preview_import(db, job)["updated"] == 0
    job = stage(db, header + "A,Point,invalid")["import_id"]
    with pytest.raises(ImportValidationError, match="coordinates"):
        preview_import(db, job)


def test_large_edit_with_column_names_matching_sql_aliases(db):
    with psycopg.connect(db) as conn:
        conn.execute("ALTER TABLE records ADD COLUMN e TEXT, ADD COLUMN t TEXT")
    job = stage(db, "_gc_id,e,t\nA,text," + "x" * 200_000)["import_id"]
    plan = preview_import(db, job)
    assert plan["updated"] == 1
    apply_import(db, job, plan["preview_id"])
    with psycopg.connect(db) as conn:
        assert conn.execute(
            "SELECT e, length(t) FROM records WHERE _id='A'"
        ).fetchone() == ("text", 200_000)


def test_failed_edit_rolls_back_entire_batch(db):
    with psycopg.connect(db) as conn:
        conn.execute("ALTER TABLE records ADD CHECK (note <> 'invalid')")
    job = stage(db, "_gc_id,note\nA,changed\nB,invalid")["import_id"]
    plan = preview_import(db, job)
    with pytest.raises(psycopg.errors.CheckViolation):
        apply_import(db, job, plan["preview_id"])
    with psycopg.connect(db) as conn:
        assert conn.execute(
            "SELECT _id, note FROM records ORDER BY _id"
        ).fetchall() == [("A", "old"), ("B", "manual")]
