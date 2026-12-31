"""Integration tests for scheduled merges against disposable PostgreSQL."""

import base64
from concurrent.futures import ThreadPoolExecutor

import psycopg
import pytest

from f.common_logic.dataset_importer_v2 import (
    apply_import,
    preview_import,
    stage_import,
)
from f.common_logic.db_operations import StructuredDBWriter
from f.common_logic.ingest import ImportValidationError, ingest


@pytest.fixture()
def db(mock_db_connection, monkeypatch, tmp_path):
    monkeypatch.setenv("DATASET_IMPORTER_DATALAKE_ROOT", str(tmp_path))
    return mock_db_connection


def sql(db, query):
    with psycopg.connect(db) as conn:
        result = conn.execute(query)
        if result.description:
            return result.fetchall()


def merge(db, rows, table="records"):
    return ingest(
        db=db,
        table_name=table,
        rows=rows,
        identity_fields=["_id"],
        legacy_key_field="_id",
        corroborating_field="root",
    )


def upload(db, text, goal="append", table="records"):
    source = {"name": "rows.csv", "data": base64.b64encode(text.encode()).decode()}
    return stage_import(db, source, goal, table)["import_id"]


def interactive(db, text, goal="append"):
    job = upload(db, text, goal)
    preview = preview_import(db, job, ["_id"] if goal == "merge" else [])
    apply_import(db, job, preview["preview_id"])
    return preview


@pytest.mark.parametrize(
    "rows", [[{"_id": " "}], [{"_id": "a"}, {}], [{"_id": 1}, {"_id": "1"}]]
)
def test_first_merge_validates_before_commit(db, rows):
    with pytest.raises(ImportValidationError, match="identity"):
        merge(db, rows)
    assert sql(
        db,
        "SELECT to_regclass('public.records'), to_regclass('public.records__columns')",
    ) == [(None, None)]


def test_mixed_history_keeps_all_keys_and_recovers_returning_records(db):
    writer = StructuredDBWriter(db, "records", use_mapping_table=True)
    writer.handle_output([{"_id": "11", "note": "old"}, {"_id": "12", "note": "late"}])
    interactive(db, "_id,note\n13,future\n,manual")
    keys = sql(db, "SELECT _id FROM records ORDER BY _id")
    result = merge(db, [{"_id": "11", "note": "new"}, {"_id": "13", "note": "future"}])
    assert result["updated"] == 1
    assert result["added"] == 0
    assert sql(db, "SELECT _id FROM records ORDER BY _id") == keys
    assert sql(db, "SELECT source_id FROM records WHERE _id='12'") == [(None,)]
    interactive(db, "note\nanother")
    assert merge(db, [{"_id": "12", "note": "late"}])["updated"] == 0
    assert merge(db, [{"_id": "12"}])["added"] == 0
    assert sql(
        db, "SELECT _id, source_id FROM records WHERE _id IN ('11','12') ORDER BY _id"
    ) == [("11", "11"), ("12", "12")]
    assert sql(
        db, "SELECT note FROM records WHERE source_id IS NULL ORDER BY note"
    ) == [("another",), ("manual",)]
    assert interactive(db, "_id,note\n11,new", "merge")["added"] == 0


def test_legacy_other_field_and_exact_name(db):
    sql(
        db,
        """
        CREATE TABLE "Form A" (_id TEXT PRIMARY KEY);
        INSERT INTO "Form A" VALUES ('A');
        CREATE TABLE "Form A__columns" (original_column TEXT, sql_column TEXT);
        INSERT INTO "Form A__columns" VALUES ('docId', '_id')
    """,
    )
    for _ in range(2):
        result = ingest(
            db=db,
            table_name="Form A",
            rows=[{"docId": "A"}],
            identity_fields=["docId"],
            legacy_key_field="docId",
        )
        assert result["added"] == 0
    assert sql(db, 'SELECT _id, "docId" FROM "Form A"') == [("A", "A")]


def test_concurrent_creation_and_replay(db):
    rows = [{"_id": i, "value": "a"} for i in range(2000)]
    with ThreadPoolExecutor(2) as pool:
        counts = list(pool.map(lambda _: merge(db, rows)["added"], range(2)))
    assert sorted(counts) == [0, len(rows)]
    assert sql(db, "SELECT to_regclass('dataset_importer_v2.import_sessions')") == [
        (None,)
    ]


def test_protect_unmapped_columns_and_keep_real_source_id(db):
    sql(
        db,
        """
        CREATE TABLE records (_id TEXT PRIMARY KEY, source_id TEXT, note TEXT);
        INSERT INTO records VALUES ('manual', 'private', 'user')
    """,
    )
    rows = [{"_id": "11", "source_id": "question", "note": "response"}]
    result = merge(db, rows)
    assert result["source_mapping"] == {
        "_id": "source_id_001",
        "source_id": "source_id_002",
        "note": "note_001",
    }
    assert merge(db, rows)["added"] == 0
    assert (
        interactive(db, "_id,source_id,note\n11,question,response", "merge")["updated"]
        == 0
    )
    assert sql(db, "SELECT source_id, note FROM records WHERE _id='manual'") == [
        ("private", "user")
    ]


def test_reserved_mapping_and_ineligible_tables(db):
    name = "x" * 54
    upload(db, "field\nvalue", "create", name)
    for table in (name, name + "_other", "data__columns"):
        with pytest.raises(ImportValidationError, match="reserved"):
            merge(db, [{"_id": 1}], table)
    sql(db, "CREATE TABLE records (note TEXT)")
    with pytest.raises(ImportValidationError, match="compatible"):
        merge(db, [{"_id": 1}])


def test_ambiguous_identity_rolls_back_mapping_and_backfill(db):
    StructuredDBWriter(db, "records", use_mapping_table=True).handle_output(
        [{"_id": "11", "note": "old"}]
    )
    interactive(db, "_id,note\n11,future")
    before = sql(db, "SELECT * FROM records ORDER BY _id")
    mappings = sql(db, "SELECT * FROM records__columns ORDER BY 1,2")
    with pytest.raises(ImportValidationError, match="Multiple existing"):
        merge(db, [{"_id": "11", "extra": "new"}])
    assert sql(db, "SELECT * FROM records ORDER BY _id") == before
    assert sql(db, "SELECT * FROM records__columns ORDER BY 1,2") == mappings


def test_database_failure_rolls_back_then_retry(db):
    StructuredDBWriter(db, "records", use_mapping_table=True).handle_output(
        [{"_id": "11", "note": "old"}]
    )
    sql(db, "ALTER TABLE records ADD CHECK (note <> 'rejected')")
    mappings = sql(db, "SELECT * FROM records__columns ORDER BY 1,2")
    with pytest.raises(psycopg.errors.CheckViolation):
        merge(db, [{"_id": "11", "extra": "new", "note": "rejected"}])
    assert sql(db, "SELECT * FROM records__columns ORDER BY 1,2") == mappings
    assert sql(db, "SELECT * FROM records") == [("11", "old")]
    assert merge(db, [{"_id": "11", "extra": "new"}])["updated"] == 1


def test_conflict_requires_evidence_for_incoming_observation(db):
    interactive(db, "root,note\nB,other", "create")
    assert merge(db, [{"_id": "11", "root": "A"}])["added"] == 1
    with pytest.raises(ImportValidationError, match="root"):
        merge(db, [{"_id": "12", "root": "B"}])
    assert sql(db, "SELECT count(*) FROM records") == [(2,)]
    sql(db, "INSERT INTO records__columns VALUES ('_id','another')")
    with pytest.raises(ImportValidationError, match="conflicting mappings"):
        merge(db, [{"_id": "11"}])


def test_wide_connector_rows_and_non_destructive_strategy(db):
    row = {f"field_{i}": str(i) for i in range(180)}
    args = dict(
        db=db, table_name="records", identity_fields=["field_1", "field_2"], rows=[row]
    )
    assert ingest(**args)["added"] == 1
    row["field_0"] = "changed"
    assert ingest(**args, update_policy="existing")["updated"] == 0
    assert ingest(**args)["updated"] == 1
    with pytest.raises(ImportValidationError, match="Merge"):
        ingest(**args, strategy="sync")


def test_unverified_legacy_or_unowned_source_fails_closed(db):
    sql(
        db,
        """
        CREATE TABLE records (_id TEXT PRIMARY KEY, source_id TEXT);
        INSERT INTO records VALUES ('11', NULL), ('G', '12')
    """,
    )
    with pytest.raises(ImportValidationError, match="legacy key"):
        merge(db, [{"_id": "11"}])
    with pytest.raises(ImportValidationError, match="Ambiguous source_id"):
        merge(db, [{"_id": "12"}])
    assert sql(db, "SELECT * FROM records ORDER BY _id") == [("11", None), ("G", "12")]


def test_conflicting_corroboration_never_updates_another_record(db):
    assert merge(db, [{"_id": "11", "root": "A"}])["columns_added"] == 2
    with pytest.raises(ImportValidationError, match="root"):
        merge(db, [{"_id": "11", "root": "B"}])
    with pytest.raises(ImportValidationError, match="root"):
        merge(db, [{"_id": "12", "root": "A"}])
    assert sql(db, "SELECT source_id, root FROM records") == [("11", "A")]


@pytest.mark.parametrize(
    "field, column", [("_id", "source_id_001"), ("docId", "docId")]
)
def test_unowned_key_returning_after_first_merge(db, field, column):
    sql(
        db,
        f"""
        CREATE TABLE records (_id TEXT PRIMARY KEY, source_id TEXT, "{column}" TEXT);
        INSERT INTO records VALUES ('G', 'question', '123');
        CREATE TABLE records__columns (original_column TEXT, sql_column TEXT);
        INSERT INTO records__columns VALUES ('source_id', 'source_id')
    """,
    )
    for key in ("123", "456", "123"):
        args = dict(
            db=db, table_name="records", rows=[{field: key}], identity_fields=[field]
        )
        if key == "123":
            with pytest.raises(ImportValidationError, match=f"Ambiguous {column}"):
                ingest(**args)
        else:
            assert ingest(**args)["added"] == 1
    assert sql(db, "SELECT count(*) FROM records") == [(2,)]


def test_scheduled_merge_never_treats_external_gc_id_as_warehouse_key(db):
    args = dict(
        db=db,
        table_name="records",
        rows=[{"_gc_id": "external", "note": "first"}],
        identity_fields=["_gc_id"],
    )
    assert ingest(**args)["added"] == 1
    key, source = sql(db, "SELECT _id, _gc_id FROM records")[0]
    assert key != source == "external"
    args["rows"][0]["note"] = "second"
    assert ingest(**args)["updated"] == 1
    assert sql(db, "SELECT _id, note FROM records") == [(key, "second")]
    with pytest.raises(ImportValidationError, match="Merge"):
        ingest(**args, strategy="reimport")


def test_unmapped_corroboration_only_blocks_matching_nonblank_values(db):
    sql(
        db,
        """
        CREATE TABLE records (_id TEXT PRIMARY KEY, root TEXT);
        INSERT INTO records VALUES ('G', 'A'), ('H', '')
        """,
    )
    with pytest.raises(ImportValidationError, match="Ambiguous root"):
        merge(db, [{"_id": "11", "root": "A"}])
    rows = [{"_id": "12", "root": "B"}, {"_id": "13", "root": ""}]
    assert merge(db, rows)["added"] == 2
    assert merge(db, rows)["added"] == 0
    with pytest.raises(ImportValidationError, match="Ambiguous root"):
        merge(db, [{"_id": "11", "root": "A"}])
    assert sql(db, "SELECT count(*) FROM records") == [(4,)]
