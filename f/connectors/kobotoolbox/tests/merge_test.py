"""Exercise the scheduled job and interactive CSV imports on the same dataset."""

import base64
import json
from urllib.parse import parse_qs, urlparse

import psycopg
import pytest
import responses

from f.common_logic.dataset_importer_v2 import (
    apply_import,
    preview_import,
    stage_import,
)
from f.common_logic.db_operations import StructuredDBWriter, conninfo
from f.connectors.kobotoolbox.kobotoolbox_responses import main
from f.export.postgres_to_file.postgres_to_csv import main as export_csv


@pytest.fixture
def job(mocked_responses, pg_database, tmp_path, monkeypatch):
    monkeypatch.setenv("DATASET_IMPORTER_DATALAKE_ROOT", str(tmp_path))
    server = "https://kobo.example.org"
    form = f"{server}/api/v2/assets/form/"
    data = form + "data/"
    mocked_responses.get(form, json={"data": data, "name": "Survey"})
    submissions = []

    def page(request):
        params = parse_qs(urlparse(request.url).query)
        start = int(params["start"][0])
        end = start + int(params["limit"][0])
        body = {
            "results": submissions[start:end],
            "next": f"{data}?start={end}" if end < len(submissions) else None,
        }
        return 200, {}, json.dumps(body)

    mocked_responses.add_callback(responses.GET, data, callback=page)

    def run(rows):
        submissions[:] = rows
        main(
            {"server_url": server, "api_key": "test"},
            "form",
            pg_database,
            "survey",
            str(tmp_path),
        )

    return run


def interactive(db, goal, contents, identity="_id"):
    upload = {"name": "survey.csv", "data": base64.b64encode(contents).decode()}
    staged = stage_import(db, upload, goal, "survey")
    keys = [identity] if goal == "merge" else []
    preview = preview_import(db, staged["import_id"], keys)
    assert apply_import(db, staged["import_id"], preview["preview_id"])["success"]
    return preview


@pytest.fixture
def warehouse(pg_database):
    with psycopg.connect(**pg_database, autocommit=True) as connection:
        yield connection


def test_csv_round_trip_and_subsequent_edits(job, pg_database, warehouse, tmp_path):
    first = {
        "_id": 11,
        "_uuid": "before",
        "meta/rootUuid": "A",
        "_geolocation": [1.5, 2.0],
        "group": [{"group/name": "Tree"}],
        "_tags": ["tag"],
        "old": "kept",
        "answer": "cleared",
        "source_id": "question",
    }
    job([first])
    saved = (tmp_path / "survey/survey.csv").read_bytes()
    preview = interactive(pg_database, "merge", saved)
    assert (preview["added"], preview["updated"], preview["unchanged"]) == (0, 0, 1)
    interactive(pg_database, "append", b"note,meta/rootUuid\nmanual,B\n")
    interactive(pg_database, "append", b"note,data_source\nother,KoboToolbox\n")
    interactive(pg_database, "append", b"_id,note\n12,future\n")

    query = "SELECT _id, source_id, note FROM survey ORDER BY _id"
    original = warehouse.execute(query).fetchall()
    assert len(original) == 4
    edited = [
        {"_id": 11, "_uuid": "after", "meta/rootUuid": "A", "renamed": "new"},
        {"_id": 12, "answer": "filled"},
    ]
    job(edited)
    job(edited)
    assert warehouse.execute(query).fetchall() == original
    assert warehouse.execute(
        "SELECT _uuid, old, renamed, answer, source_id_001 FROM survey WHERE source_id='11'"
    ).fetchone() == ("after", "kept", "new", None, "question")
    assert warehouse.execute(
        "SELECT answer FROM survey WHERE note='future'"
    ).fetchone() == ("filled",)


def test_legacy_returning_submission_and_manual_append(job, pg_database, warehouse):
    StructuredDBWriter(
        conninfo(pg_database),
        "survey",
        use_mapping_table=True,
        reverse_properties_separated_by="/",
    ).handle_output([{"_id": "11", "_uuid": "old"}, {"_id": "12", "_uuid": "old"}])
    job([{"_id": 11, "_uuid": "changed"}])
    interactive(pg_database, "append", b"note\nmanual\n")
    manual_key = warehouse.execute(
        "SELECT _id FROM survey WHERE note='manual'"
    ).fetchone()[0]
    rows = [{"_id": 11, "_uuid": "changed"}, {"_id": 12, "_uuid": "old"}]
    job(rows)
    job(rows)
    assert warehouse.execute(
        "SELECT _id, source_id, _uuid, note FROM survey ORDER BY source_id"
    ).fetchall() == [
        ("11", "11", "changed", None),
        ("12", "12", "old", None),
        (manual_key, None, None, "manual"),
    ]


def test_new_identity_on_note_only_v2_table(job, pg_database, warehouse):
    interactive(pg_database, "create", b"note\nmanual\n")
    before = warehouse.execute("SELECT _id FROM survey").fetchone()
    job([{"_id": 11}])
    job([{"_id": 11}])
    assert (
        warehouse.execute("SELECT _id FROM survey WHERE note='manual'").fetchone()
        == before
    )
    assert warehouse.execute(
        "SELECT source_id FROM survey ORDER BY source_id"
    ).fetchall() == [("11",), (None,)]


def test_new_identity_on_v2_table_with_unmapped_column(job, pg_database, warehouse):
    interactive(pg_database, "create", b"note\nmanual\n")
    warehouse.execute("ALTER TABLE survey ADD COLUMN source_id text")
    warehouse.execute("UPDATE survey SET source_id='user value'")
    job([{"_id": 11}])
    job([{"_id": 11}])
    assert warehouse.execute(
        "SELECT source_id, source_id_001, note FROM survey ORDER BY note"
    ).fetchall() == [("user value", None, "manual"), (None, "11", None)]


def test_missing_id_with_same_root_rolls_back(job, pg_database, warehouse):
    interactive(pg_database, "create", b"note,meta/rootUuid\nmanual,A\n")
    before = warehouse.execute("SELECT * FROM survey").fetchall()
    with pytest.raises(ValueError, match="rootUuid"):
        job([{"_id": 11, "meta/rootUuid": "A"}])
    assert warehouse.execute("SELECT * FROM survey").fetchall() == before


@pytest.mark.parametrize("bad", [{}, {"_id": None}, {"_id": " "}, {"_id": 1}, None])
def test_invalid_second_page_never_writes_first(job, warehouse, bad):
    with pytest.raises(ValueError, match="_id"):
        job([{"_id": i} for i in range(1, 1001)] + [bad])
    assert warehouse.execute("SELECT to_regclass('survey')").fetchone() == (None,)


def test_multiple_pages_and_wide_form_retry(job, warehouse):
    rows = [{"_id": i} for i in range(1, 1002)]
    rows[-1].update({f"q{i}": i for i in range(160)})
    job(rows)
    job(rows)
    assert warehouse.execute(
        "SELECT count(*), count(DISTINCT source_id), max(q159) FROM survey"
    ).fetchone() == (1001, 1001, "159")


def test_warehouse_export_between_scheduled_pulls(
    job, pg_database, warehouse, tmp_path
):
    job([{"_id": 11, "species": "Jaguar"}])
    interactive(pg_database, "append", b"note\nmanual\n")

    def snapshot():
        return warehouse.execute(
            "SELECT _id, source_id, species, note FROM survey ORDER BY _id"
        ).fetchall()

    original = snapshot()
    columns = warehouse.execute("SELECT * FROM survey LIMIT 0").description
    export_csv(pg_database, "survey", str(tmp_path))
    saved = (tmp_path / "survey.csv").read_bytes()
    edited = saved.replace(b"Jaguar", b"Panthera onca").replace(b"manual", b"reviewed")
    preview = interactive(pg_database, "merge", edited, identity="_gc_id")
    assert preview["updated"] == 2
    assert preview["added"] == preview["deleted"] == preview["columns_added"] == 0
    assert warehouse.execute(
        "SELECT species FROM survey WHERE source_id='11'"
    ).fetchall() == [("Panthera onca",)]

    # The upstream source owns species. Only the manual row owns the note.
    job([{"_id": 11, "species": "Jaguar"}])
    assert snapshot() == [
        (key, source, species, "reviewed" if note else None)
        for key, source, species, note in original
    ]
    assert [
        c.name for c in warehouse.execute("SELECT * FROM survey LIMIT 0").description
    ] == [c.name for c in columns]
