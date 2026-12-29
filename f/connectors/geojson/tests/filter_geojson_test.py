import json

import psycopg
import pytest

from f.connectors.geojson.filter_geojson import (
    boundary_geometry,
    feature_id,
    features_within,
    main,
)

# A unit square from (0, 0) to (1, 1).
SQUARE = {
    "type": "Polygon",
    "coordinates": [[[0, 0], [1, 0], [1, 1], [0, 1], [0, 0]]],
}


def point(x, y, fid=None, **properties):
    feature = {
        "type": "Feature",
        "geometry": {"type": "Point", "coordinates": [x, y]},
        "properties": properties,
    }
    if fid is not None:
        feature["id"] = fid
    return feature


def collection(*features):
    return {"type": "FeatureCollection", "features": list(features)}


def write(path, data):
    path.write_text(json.dumps(data))


@pytest.fixture
def datalake(tmp_path):
    write(tmp_path / "boundary.geojson", {"type": "Feature", "geometry": SQUARE})
    return tmp_path


def run(datalake, pg_database, features):
    write(datalake / "national.geojson", collection(*features))
    return main(
        input_geojson="national.geojson",
        filter_geojson="boundary.geojson",
        db=pg_database,
        db_table_name="gov_parcels",
        attachment_root=str(datalake),
    )


def table_ids(pg_database):
    with psycopg.connect(autocommit=True, **pg_database) as conn:
        rows = conn.execute("SELECT _id FROM gov_parcels").fetchall()
    return sorted(row[0] for row in rows)


def test_writes_only_features_within_boundary(datalake, pg_database):
    result = run(
        datalake,
        pg_database,
        [
            point(0.5, 0.5, "inside", name="A"),
            point(1, 0.5, "on_edge"),
            point(5, 5, "outside"),
            {
                "type": "Feature",
                "id": "no_geometry",
                "geometry": None,
                "properties": {},
            },
        ],
    )

    assert result == {
        "db_table_name": "gov_parcels",
        "features_total": 4,
        "features_within_boundary": 2,
        "features_without_geometry": 1,
        "new_features": 2,
        "boundary_bbox": [[0.0, 0.0], [1.0, 1.0]],
    }
    assert table_ids(pg_database) == ["inside", "on_edge"]


def test_new_features_count_only_first_writes(datalake, pg_database):
    first = run(datalake, pg_database, [point(0.5, 0.5, "a"), point(0.2, 0.2, "b")])
    assert first["new_features"] == 2

    # The same features again, one with a changed property: nothing is new.
    again = run(
        datalake,
        pg_database,
        [point(0.5, 0.5, "a", name="renamed"), point(0.2, 0.2, "b")],
    )
    assert again["new_features"] == 0
    assert again["features_within_boundary"] == 2

    added = run(
        datalake,
        pg_database,
        [point(0.5, 0.5, "a"), point(0.2, 0.2, "b"), point(0.7, 0.7, "c")],
    )
    assert added["new_features"] == 1


def test_features_without_id_keep_their_row_across_runs(datalake, pg_database):
    features = [point(0.5, 0.5, name="A"), point(0.2, 0.2, name="B")]
    assert run(datalake, pg_database, features)["new_features"] == 2
    assert run(datalake, pg_database, features)["new_features"] == 0
    assert len(table_ids(pg_database)) == 2


def test_no_features_within_boundary_writes_nothing(datalake, pg_database):
    result = run(datalake, pg_database, [point(5, 5, "outside")])

    assert result["features_within_boundary"] == 0
    assert result["new_features"] == 0
    with psycopg.connect(autocommit=True, **pg_database) as conn:
        exists = conn.execute("SELECT to_regclass('public.gov_parcels')").fetchone()[0]
    assert exists is None


def test_lines_and_polygons_that_cross_the_boundary_are_kept():
    boundary = boundary_geometry(SQUARE)
    crossing_line = {
        "type": "Feature",
        "id": "line",
        "geometry": {"type": "LineString", "coordinates": [[-1, 0.5], [2, 0.5]]},
        "properties": {},
    }
    overlapping_polygon = {
        "type": "Feature",
        "id": "polygon",
        "geometry": {
            "type": "Polygon",
            "coordinates": [[[0.9, 0.9], [2, 0.9], [2, 2], [0.9, 2], [0.9, 0.9]]],
        },
        "properties": {},
    }
    within, _ = features_within(
        [crossing_line, overlapping_polygon, point(-1, -1, "outside")], boundary
    )
    assert [f["id"] for f in within] == ["line", "polygon"]


def test_boundary_collection_with_several_polygons():
    far_square = {
        "type": "Polygon",
        "coordinates": [[[10, 10], [11, 10], [11, 11], [10, 11], [10, 10]]],
    }
    boundary = boundary_geometry(
        collection(
            {"type": "Feature", "geometry": SQUARE, "properties": {}},
            {"type": "Feature", "geometry": far_square, "properties": {}},
        )
    )
    within, _ = features_within(
        [point(0.5, 0.5, "a"), point(10.5, 10.5, "b"), point(5, 5, "c")], boundary
    )
    assert [f["id"] for f in within] == ["a", "b"]


def test_self_intersecting_boundary_is_repaired():
    bowtie = {
        "type": "Polygon",
        "coordinates": [[[0, 0], [1, 1], [1, 0], [0, 1], [0, 0]]],
    }
    within, _ = features_within([point(0.9, 0.5, "a")], boundary_geometry(bowtie))
    assert [f["id"] for f in within] == ["a"]


def test_boundary_without_polygon_raises():
    with pytest.raises(ValueError, match="no polygon"):
        boundary_geometry(collection(point(0, 0)))


def test_feature_id_hash_is_stable_and_ignores_key_order():
    a = {
        "geometry": {"type": "Point", "coordinates": [1, 2]},
        "properties": {"x": 1, "y": 2},
    }
    b = {
        "properties": {"y": 2, "x": 1},
        "geometry": {"coordinates": [1, 2], "type": "Point"},
    }
    assert feature_id(a) == feature_id(b)
    assert feature_id({**a, "id": 7}) == "7"
