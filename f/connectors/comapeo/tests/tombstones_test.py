import json
from pathlib import Path

import psycopg
import pytest
import requests
from psycopg import sql

from f.connectors.comapeo.comapeo_pull import main


@pytest.fixture
def pull(mocked_responses, pg_database, tmp_path):
    server = {"server_url": "http://archive.example", "access_token": "test"}
    projects_url = server["server_url"] + "/projects"

    def run(observations, tracks=(), *, observation_status=200):
        mocked_responses.reset()
        mocked_responses.get(
            projects_url, json={"data": [{"projectId": "p", "name": "Workshop"}]}
        )
        for endpoint in ("field", "preset"):
            mocked_responses.get(f"{projects_url}/p/{endpoint}", json={"data": []})
        mocked_responses.get(
            f"{projects_url}/p/observation",
            json=observations,
            status=observation_status,
        )
        mocked_responses.get(f"{projects_url}/p/track", json={"data": tracks})
        return main(server, [], pg_database, attachment_root=tmp_path)

    return run


def warehouse_ids(db, kind):
    table = sql.Identifier(f"comapeo_workshop_{kind}")
    with psycopg.connect(**db) as conn:
        return [
            row[0]
            for row in conn.execute(
                sql.SQL("SELECT _id FROM {} ORDER BY _id").format(table)
            )
        ]


def feature_ids(path):
    return [feature["id"] for feature in json.loads(path.read_text())["features"]]


def test_deletion_restore_and_replay(pull, tmp_path, pg_database):
    directory = tmp_path / "comapeo/workshop"
    # User tags colliding with reserved fields must never change the source identity.
    active = {
        "docId": "training",
        "tags": {"docId": "someone-else", "_id": "other", "deleted": True},
    }
    tombstone = {"docId": "training", "deleted": True, "tags": {"deleted": False}}
    # On a first-ever pull a tombstone has no corresponding warehouse table.
    pull({"data": [tombstone]}, [tombstone])
    with psycopg.connect(**pg_database) as conn:
        assert conn.execute(
            "SELECT to_regclass('comapeo_workshop_observations')"
        ).fetchone() == (None,)

    pull({"data": [active]}, [active])
    for kind in ("observations", "tracks"):
        assert warehouse_ids(pg_database, kind) == ["training"]
        assert feature_ids(directory / f"workshop_{kind}.geojson") == ["training"]

    # The same docId can exist in a different table and remain active there.
    pull({"data": [tombstone]}, [active])
    assert warehouse_ids(pg_database, "observations") == []
    assert warehouse_ids(pg_database, "tracks") == ["training"]

    for version in ("v1", "v2"):
        deleted = dict(tombstone, versionId=version)
        # A deleted observation must not attempt to download its attachments.
        observation = dict(
            deleted, attachments=[{"url": "http://archive.example/missing"}]
        )
        pull({"data": [observation]}, [deleted])
        for kind in ("observations", "tracks"):
            assert warehouse_ids(pg_database, kind) == []
            export = directory / f"workshop_{kind}.geojson"
            exported_features = json.loads(export.read_text())["features"]
            assert [feature["id"] for feature in exported_features] == ["training"]
            assert exported_features[0]["properties"]["deleted"] == "True"
            assert exported_features[0]["properties"]["version_id"] == version
            sidecar = directory / f"workshop_{kind}__deleted.geojson"
            features = json.loads(sidecar.read_text())["features"]
            assert len(features) == 1
            assert features[0]["id"] == "training"
            assert features[0]["geometry"] is None
            assert features[0]["properties"]["version_id"] == version

    pull({"data": [active]}, [active])
    pull({"data": []})  # Valid empty responses preserve previous outputs.
    for kind in ("observations", "tracks"):
        assert warehouse_ids(pg_database, kind) == ["training"]
        assert feature_ids(directory / f"workshop_{kind}.geojson") == ["training"]
        assert feature_ids(directory / f"workshop_{kind}__deleted.geojson") == [
            "training"
        ]


@pytest.mark.parametrize("failure", ["read", "write"])
def test_sidecar_failure_still_cleans_warehouse(
    pull, tmp_path, pg_database, caplog, monkeypatch, failure
):
    pull({"data": [{"docId": "training"}, {"docId": "keep"}]})
    directory = tmp_path / "comapeo/workshop"
    sidecar = directory / "workshop_observations__deleted.geojson"
    old_contents = (
        "incomplete JSON"
        if failure == "read"
        else '{"type":"FeatureCollection","features":[]}'
    )
    sidecar.write_text(old_contents)
    if failure == "write":

        def fail_replace(self, target):
            raise OSError("sidecar replacement failed")

        monkeypatch.setattr(Path, "replace", fail_replace)
    pull({"data": [{"docId": "training", "deleted": True}, {"docId": "keep"}]})
    assert warehouse_ids(pg_database, "observations") == ["keep"]
    assert feature_ids(directory / "workshop_observations.geojson") == [
        "training",
        "keep",
    ]
    assert sidecar.read_text() == old_contents
    assert "Failed to capture deleted features" in caplog.text


def test_invalid_pull_preserves_table_and_file(pull, tmp_path, pg_database):
    pull({"data": [{"docId": "training"}]})
    bad_batches = [
        ({}, 200, ValueError),
        ({"data": []}, 503, requests.HTTPError),
        ({"data": [{"deleted": True}]}, 200, ValueError),
        (
            {"data": [{"docId": "training"}, {"docId": "training", "deleted": True}]},
            200,
            ValueError,
        ),
    ]
    for payload, status, error in bad_batches:
        with pytest.raises(error):
            pull(payload, observation_status=status)
        assert warehouse_ids(pg_database, "observations") == ["training"]
        assert feature_ids(
            tmp_path / "comapeo/workshop/workshop_observations.geojson"
        ) == ["training"]


def test_delete_failure_fails_run(pull, pg_database):
    pull({"data": [{"docId": "training"}]})
    with psycopg.connect(**pg_database) as conn:
        conn.execute(
            "CREATE TABLE dependent (record_id text REFERENCES comapeo_workshop_observations(_id))"
        )
        conn.execute("INSERT INTO dependent VALUES ('training')")
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        pull({"data": [{"docId": "training", "deleted": True}]})
    assert warehouse_ids(pg_database, "observations") == ["training"]
