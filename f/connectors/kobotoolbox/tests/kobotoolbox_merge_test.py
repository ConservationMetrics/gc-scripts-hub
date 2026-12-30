"""Alternate synthetic scheduled Kobo responses with interactive imports."""

import base64
import csv
import json

import psycopg
import pytest
import requests

from f.common_logic import dataset_importer_v2 as importer
from f.common_logic.db_operations import StructuredDBWriter, conninfo
from f.connectors.kobotoolbox import kobotoolbox_responses as kobo


@pytest.fixture
def run_job(pg_database, tmp_path, monkeypatch, mocked_responses):
    monkeypatch.setenv("DATASET_IMPORTER_DATALAKE_ROOT", str(tmp_path / "uploads"))
    server = "https://example.org"
    data = server + "/data/"
    mocked_responses.get(server + "/api/v2/assets/form/", json={"data": data})

    def run(rows, fail_page=False):
        mocked_responses.replace("GET", data, json={"results": rows, "next": fail_page})
        if fail_page:
            mocked_responses.get(data, status=503)
        kobo.main(
            {"api_key": "example", "server_url": server},
            "form",
            pg_database,
            db_table_name="survey",
            attachment_root=tmp_path,
        )

    mocked_responses.get(data, json={"results": []})
    return run


def upload(db, goal, rows):
    # GeoJSON properties exercise V2 without loading its CSV conversion dependencies.
    data = {
        "type": "FeatureCollection",
        "features": [{"type": "Feature", "properties": row} for row in rows],
    }
    file = {
        "name": "survey.geojson",
        "data": base64.b64encode(json.dumps(data).encode()).decode(),
    }
    staged = importer.stage_import(db, file, goal, "survey")
    key = staged["import_id"]
    review = importer.preview_import(db, key, ["_id"] if goal == "merge" else None)
    importer.apply_import(db, key, review["preview_id"])


def legacy(db, rows):
    StructuredDBWriter(
        conninfo(db),
        "survey",
        use_mapping_table=True,
        reverse_properties_separated_by="/",
    ).handle_output([dict(row, data_source="KoboToolbox") for row in rows])


@pytest.mark.parametrize("start", ["fresh", "legacy", "importer"])
def test_merge_round_trip(pg_database, run_job, start, tmp_path):
    first = {"_id": "41", "meta/rootUuid": "r", "_uuid": "a", "old": "keep"}
    second = {"_id": "42", "old": "also keep"}  # No root UUID.
    if start == "legacy":
        legacy(pg_database, [first, second])
    if start == "importer":
        upload(pg_database, "create", [first, second])

    with psycopg.connect(autocommit=True, **pg_database) as conn:

        def keys():
            return set(conn.execute("SELECT _id FROM survey").fetchall())

        before = keys() if start != "fresh" else set()
        run_job([first, second])
        original = keys()
        assert before <= original and len(original) == 2
        run_job([first, second])
        assert keys() == original
        upload(
            pg_database, "append", [{"note": "manual"}, {"_id": "43", "note": "future"}]
        )
        upload(
            pg_database, "merge", [{"_id": "41", "note": "retain", "_uuid": "manual"}]
        )
        all_keys = keys()
        latest = [
            {"_id": 41, "meta/rootUuid": "r", "_uuid": "b", "new": "yes", "blank": ""},
            {"_id": 43, "new": "arrived", "_geolocation": [1, 2]},
        ]
        run_job(latest)
        run_job(latest)
        assert keys() == all_keys
        assert conn.execute(
            'SELECT source_id, "rootUuid__meta", _uuid, old, new, blank, note '
            "FROM survey ORDER BY source_id"
        ).fetchall() == [
            ("41", "r", "b", "keep", "yes", None, "retain"),
            ("42", None, None, "also keep", None, None, None),
            ("43", None, None, None, "arrived", None, "future"),
            (None, None, None, None, None, None, "manual"),
        ]
        with (tmp_path / "survey/survey.csv").open() as stream:
            rows = list(csv.DictReader(stream))
        assert list(rows[0]) == [
            "_id",
            "_uuid",
            "blank",
            "data_source",
            "g__coordinates",
            "g__type",
            "meta/rootUuid",
            "new",
        ]
        assert rows[0]["meta/rootUuid"] == "r" and rows[0]["blank"] == ""
        assert rows[1]["g__coordinates"] == "[2.0, 1.0]"


def test_partial_legacy_mapping_with_user_source_id(pg_database, run_job):
    legacy(pg_database, [{"_id": "11", "source_id": "answer"}])
    upload(pg_database, "append", [{"_id": "12"}, {"note": "independent"}])
    run_job([{"_id": 11}, {"_id": 12}])
    with psycopg.connect(**pg_database) as conn:
        assert conn.execute(
            "SELECT source_id_001, source_id, note FROM survey ORDER BY source_id_001"
        ).fetchall() == [
            ("11", "answer", None),
            ("12", None, None),
            (None, None, "independent"),
        ]


def test_ambiguous_backfill_rolls_back(pg_database, run_job):
    legacy(pg_database, [{"_id": "11"}])
    upload(pg_database, "append", [{"_id": "11"}])
    with pytest.raises(ValueError):
        run_job([{"_id": 11, "extra": "new"}])
    with psycopg.connect(**pg_database) as conn:
        assert conn.execute(
            "SELECT source_id FROM survey WHERE _id = '11'"
        ).fetchone() == (None,)
        assert conn.execute("SELECT COUNT(*) FROM survey").fetchone() == (2,)


def test_unverified_primary_key_is_never_promoted(pg_database, run_job):
    with psycopg.connect(**pg_database) as conn:
        conn.execute(
            "CREATE TABLE survey (_id text PRIMARY KEY); INSERT INTO survey VALUES ('11')"
        )
    with pytest.raises(ValueError, match="Cannot verify"):
        run_job([{"_id": 11}])
    with psycopg.connect(**pg_database) as conn:
        assert conn.execute("SELECT * FROM survey").fetchall() == [("11",)]


def test_failed_page_and_invalid_batch_leave_legacy_rows_intact(pg_database, run_job):
    legacy(pg_database, [{"_id": "11"}])
    with pytest.raises(ValueError, match="numeric"):
        run_job([{"answer": "missing ID"}])
    with pytest.raises(ValueError):
        run_job([{"_id": 11}, {"_id": 11}])
    with pytest.raises(requests.HTTPError):
        run_job([{"_id": 11, "extra": "new"}], fail_page=True)
    with psycopg.connect(**pg_database) as conn:
        assert conn.execute("SELECT * FROM survey").fetchall() == [
            ("11", "KoboToolbox")
        ]


def test_recover_absent_legacy_submission_only_on_its_return(pg_database, run_job):
    legacy(pg_database, [{"_id": "11", "meta/rootUuid": "root"}])
    run_job([{"_id": 22}])
    with psycopg.connect(autocommit=True, **pg_database) as conn:
        assert conn.execute(
            "SELECT source_id FROM survey WHERE _id = '11'"
        ).fetchone() == (None,)
        with pytest.raises(ValueError, match="Cannot verify"):
            run_job([{"_id": 33, "meta/rootUuid": "root"}])
        run_job([{"_id": 11}])
        assert conn.execute(
            "SELECT source_id FROM survey ORDER BY source_id"
        ).fetchall() == [("11",), ("22",)]


def test_v2_without_submission_id_is_never_backfilled(pg_database, run_job):
    legacy(pg_database, [{"_id": "11"}])
    upload(pg_database, "append", [{"meta/rootUuid": "unknown"}])
    with pytest.raises(ValueError, match="Cannot verify"):
        run_job([{"_id": 22}])


def test_unmapped_user_column_cannot_override_legacy_key(pg_database, run_job):
    legacy(pg_database, [{"_id": "11"}])
    with psycopg.connect(**pg_database) as conn:
        conn.execute("ALTER TABLE survey ADD COLUMN source_id text DEFAULT '22'")
    with pytest.raises(ValueError, match="Cannot verify"):
        run_job([{"_id": 22}])


@pytest.mark.parametrize("key,root", [(11, "other"), (22, "root")])
def test_conflicting_v2_identity_rolls_back(pg_database, run_job, key, root):
    upload(pg_database, "create", [{"_id": "11", "meta/rootUuid": "root"}])
    with pytest.raises(ValueError, match="conflicting"):
        run_job([{"_id": key, "meta/rootUuid": root}])
    with psycopg.connect(**pg_database) as conn:
        assert conn.execute(
            'SELECT source_id, "rootUuid__meta" FROM survey'
        ).fetchall() == [("11", "root")]
