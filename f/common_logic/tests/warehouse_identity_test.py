"""Warehouse exports use the standard four goals and explicit identity selection."""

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


def stage(db, csv, goal="merge", table="records"):
    name = "records.csv"
    upload = {"name": name, "data": base64.b64encode(csv.encode()).decode()}
    return stage_import(db, upload, goal, table)


def test_update_existing_subset_only(db):
    staged = stage(
        db, 'note,_gc_id,g__type,g__coordinates\n"multi\nline",A,Point,"[1,2]"'
    )
    assert {"note", "_gc_id"}.issubset(staged["eligible_identity_fields"])
    assert staged["source_mapping"]["_gc_id"] == "_id"
    job = staged["import_id"]
    with pytest.raises(ImportValidationError, match="identity"):
        preview_import(db, job)
    plan = preview_import(db, job, ["_gc_id"])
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
        ("_gc_id,_id\nA,B", "internal _id"),
        ("_gc_id,_gc_id\nA,B", "duplicate"),
        ("_gc_id,Note\nA,new", "existing columns"),
        ("_gc_id,note\nA,private,extra", "CSV"),
        ("_gc_id,note\nA", "CSV"),
        ("_gc_id,g__type\nA,Point", "geometry"),
        ("_gc_id,note\nA,old\n\\.\nB,new", "CSV"),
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
    plan = preview_import(db, job, ["_gc_id"])
    with psycopg.connect(db) as conn:
        conn.execute("ALTER TABLE records DROP COLUMN note")
    with pytest.raises(ImportValidationError, match="changed"):
        apply_import(db, job, plan["preview_id"])
    with pytest.raises(ImportValidationError, match="changed"):
        preview_import(db, job, ["_gc_id"])


def test_wrong_table_name_and_colliding_field(db):
    edits = "_gc_id,note\nA,new"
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
    assert preview_import(db, job, ["_gc_id"])["updated"] == 0
    job = stage(db, header + "A,Point,invalid")["import_id"]
    with pytest.raises(ImportValidationError, match="coordinates"):
        preview_import(db, job, ["_gc_id"])


def test_large_edit_with_column_names_matching_sql_aliases(db):
    with psycopg.connect(db) as conn:
        conn.execute("ALTER TABLE records ADD COLUMN e TEXT, ADD COLUMN t TEXT")
    job = stage(db, "_gc_id,e,t\nA,text," + "x" * 200_000)["import_id"]
    plan = preview_import(db, job, ["_gc_id"])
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
    plan = preview_import(db, job, ["_gc_id"])
    with pytest.raises(psycopg.errors.CheckViolation):
        apply_import(db, job, plan["preview_id"])
    with psycopg.connect(db) as conn:
        assert conn.execute(
            "SELECT _id, note FROM records ORDER BY _id"
        ).fetchall() == [("A", "old"), ("B", "manual")]


@pytest.mark.parametrize("goal", ["create", "append"])
def test_insert_goals_discard_warehouse_ids(db, goal):
    table = "duplicate" if goal == "create" else "records"
    staged = stage(db, "_gc_id,note\nA,one\nA,two\n,three", goal, table)
    job = staged["import_id"]
    plan = preview_import(db, job, ["_gc_id"])
    assert plan["added"] == 3
    apply_import(db, job, plan["preview_id"])
    with psycopg.connect(db) as conn:
        rows = conn.execute(
            f"SELECT _id FROM {table} WHERE note IN ('one','two','three')"
        ).fetchall()
        assert len(set(rows)) == 3
        assert not {"A", "B", "", None}.intersection(row[0] for row in rows)
        assert conn.execute(
            "SELECT count(*) FROM information_schema.columns WHERE table_name=%s "
            "AND column_name='_gc_id'",
            (table,),
        ).fetchone() == (0,)


def test_unselected_warehouse_id_ignored_for_updates_and_inserts(db):
    staged = stage(
        db,
        "_gc_id,source_id,note\nB,11,corrected\nB,12,new\n,13,another",
    )
    job = staged["import_id"]
    plan = preview_import(db, job, ["source_id"])
    assert plan["updated"] == 1
    assert plan["added"] == 2
    apply_import(db, job, plan["preview_id"])
    with psycopg.connect(db) as conn:
        assert conn.execute(
            "SELECT _id, note FROM records WHERE _id IN ('A','B') ORDER BY _id"
        ).fetchall() == [("A", "corrected"), ("B", "manual")]
        assert conn.execute(
            "SELECT source_id, note FROM records WHERE _id NOT IN ('A','B') ORDER BY source_id"
        ).fetchall() == [("12", "new"), ("13", "another")]


@pytest.mark.parametrize("policy", ["imported", "existing"])
def test_sync_with_composite_identity_retains_deletion_and_update_policy(db, policy):
    job = stage(db, "_gc_id,source_id,note\nA,11,new", "sync")["import_id"]
    plan = preview_import(db, job, ["source_id", "_gc_id"], policy)
    assert plan["updated"] == int(policy == "imported")
    assert plan["added"] == 0
    assert plan["deleted"] == 1
    apply_import(db, job, plan["preview_id"])
    with psycopg.connect(db) as conn:
        assert conn.execute("SELECT _id, note FROM records").fetchall() == [
            ("A", "new" if policy == "imported" else "old")
        ]


@pytest.mark.parametrize(
    "rows, error",
    [
        ("A,11\nA,11", "Duplicate"),
        ("A,", "Incomplete"),
        ("A,12", "_gc_id"),
        ("unknown,11", "_gc_id"),
    ],
)
def test_all_parts_of_selected_identity_must_match(db, rows, error):
    job = stage(db, "_gc_id,source_id\n" + rows, "sync")["import_id"]
    with pytest.raises(ImportValidationError, match=error):
        preview_import(db, job, ["_gc_id", "source_id"])


def test_sync_with_only_warehouse_ids_keeps_matched_values(db):
    job = stage(db, "_gc_id\nA\n", "sync")["import_id"]
    plan = preview_import(db, job, ["_gc_id"])
    assert plan["updated"] == plan["added"] == 0
    assert plan["deleted"] == plan["unchanged"] == 1
    apply_import(db, job, plan["preview_id"])
    with psycopg.connect(db) as conn:
        assert conn.execute("SELECT _id, note FROM records").fetchall() == [
            ("A", "old")
        ]
