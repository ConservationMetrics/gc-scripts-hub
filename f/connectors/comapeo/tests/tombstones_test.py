import json

import psycopg
import pytest
import requests
from psycopg import sql

from f.connectors.comapeo.comapeo_pull import main


@pytest.fixture
def pull(mocked_responses, pg_database, tmp_path):
    server = {"server_url": "http://archive.example", "access_token": "test"}
    projects_url = server["server_url"] + "/projects"

    def run(observations, tracks=(), *, track_status=200):
        mocked_responses.reset()
        mocked_responses.get(
            projects_url, json={"data": [{"projectId": "p", "name": "Workshop"}]}
        )
        for endpoint in ("field", "preset"):
            mocked_responses.get(f"{projects_url}/p/{endpoint}", json={"data": []})
        mocked_responses.get(
            f"{projects_url}/p/observation", json={"data": observations}
        )
        mocked_responses.get(
            f"{projects_url}/p/track", json={"data": tracks}, status=track_status
        )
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


def deleted_counts(caplog):
    return [
        record.getMessage()
        for record in caplog.records
        if record.getMessage().startswith("Total rows deleted")
    ]


def test_deletion_restore_and_replay(pull, tmp_path, pg_database, caplog):
    caplog.set_level("INFO")
    directory = tmp_path / "comapeo/workshop"
    # User tags colliding with reserved fields must never change the source identity.
    active = {
        "docId": "training",
        "tags": {"docId": "someone-else", "_id": "other", "deleted": True},
    }
    tombstone = {"docId": "training", "deleted": True, "tags": {"deleted": False}}
    # On a first-ever pull a tombstone has no corresponding warehouse table.
    pull([tombstone], [tombstone])
    with psycopg.connect(**pg_database) as conn:
        assert conn.execute(
            "SELECT to_regclass('comapeo_workshop_observations')"
        ).fetchone() == (None,)

    keep = {"docId": "keep"}
    pull([active, keep], [active])
    assert warehouse_ids(pg_database, "observations") == ["keep", "training"]
    assert warehouse_ids(pg_database, "tracks") == ["training"]

    # A mixed response keeps only the active feature in both outputs.
    caplog.clear()
    pull([tombstone, keep], [active])
    # Only rows previously in the warehouse count as deleted.
    assert deleted_counts(caplog) == [
        "Total rows deleted: 1",  # observations
        "Total rows deleted: 0",  # tracks
    ]
    assert warehouse_ids(pg_database, "observations") == ["keep"]
    assert feature_ids(directory / "workshop_observations.geojson") == ["keep"]
    assert warehouse_ids(pg_database, "tracks") == ["training"]

    # A tombstone-only pull replaces the GeoJSON with an empty collection.
    observation = dict(
        tombstone, attachments=[{"url": "http://archive.example/missing"}]
    )
    pull([observation], [tombstone])
    for kind in ("observations", "tracks"):
        export = directory / f"workshop_{kind}.geojson"
        assert json.loads(export.read_text()) == {
            "type": "FeatureCollection",
            "features": [],
        }
        assert not (directory / f"workshop_{kind}__deleted.geojson").exists()
    assert warehouse_ids(pg_database, "observations") == ["keep"]
    assert warehouse_ids(pg_database, "tracks") == []

    pull([active], [active])
    pull([])  # Valid empty responses preserve previous outputs.
    assert warehouse_ids(pg_database, "observations") == ["keep", "training"]
    assert warehouse_ids(pg_database, "tracks") == ["training"]
    for kind in ("observations", "tracks"):
        assert feature_ids(directory / f"workshop_{kind}.geojson") == ["training"]


def test_new_observations_count_only_first_writes(pull):
    def new_observations(observations):
        return pull(observations)["Workshop"]["new_observations"]

    assert new_observations([{"docId": "a"}, {"docId": "b"}]) == 2
    # Re-fetching the same observations is not new, even when one was edited.
    edited = {"docId": "a", "tags": {"notes": "edited"}}
    assert new_observations([edited, {"docId": "b"}]) == 0
    assert new_observations([{"docId": "a"}, {"docId": "b"}, {"docId": "c"}]) == 1
    assert new_observations([]) == 0
    # A restored observation is written again, so it counts as new.
    assert new_observations([{"docId": "a", "deleted": True}]) == 0
    assert new_observations([{"docId": "a"}]) == 1


@pytest.mark.parametrize(
    ("observations", "track_status", "error"),
    [
        ([{"docId": "training", "deleted": True}], 503, requests.HTTPError),
        ([{"deleted": True}], 200, ValueError),
        (
            [{"docId": "training"}, {"docId": "training", "deleted": True}],
            200,
            ValueError,
        ),
    ],
)
def test_invalid_pull_preserves_table_and_file(
    pull, tmp_path, pg_database, observations, track_status, error
):
    pull([{"docId": "training"}])
    with pytest.raises(error):
        pull(observations, track_status=track_status)
    assert warehouse_ids(pg_database, "observations") == ["training"]
    assert feature_ids(tmp_path / "comapeo/workshop/workshop_observations.geojson") == [
        "training"
    ]


def test_delete_failure_fails_run(pull, pg_database):
    pull([{"docId": "training"}])
    with psycopg.connect(**pg_database) as conn:
        conn.execute(
            "CREATE TABLE dependent (record_id text REFERENCES comapeo_workshop_observations(_id))"
        )
        conn.execute("INSERT INTO dependent VALUES ('training')")
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        pull([{"docId": "training", "deleted": True}])
    assert warehouse_ids(pg_database, "observations") == ["training"]
