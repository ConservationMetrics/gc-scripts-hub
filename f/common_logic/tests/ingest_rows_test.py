"""Examples of the warehouse payload contract shared with Dataset Importer."""

import psycopg

from f.common_logic import dataset_importer_v2 as importer
from f.common_logic.ingest import prepare_rows, source_mapping


def test_csv_payload_reuses_legacy_names_and_separates_uploaded_id():
    rows = importer._parse_csv(
        b"_id,source_id,Bird Name,meta/rootUuid,Notes\n17,user,Ibis,r1,\n"
    )
    mapping = source_mapping(
        rows, existing_mapping={"Notes": "note"}, target_columns=["BirdName", "note"]
    )
    assert prepare_rows(None, rows, mapping) == [
        {
            "source_id": "17",
            "source_id_001": "user",
            "BirdName": "Ibis",
            "rootUuid__meta": "r1",
            "note": None,
        }
    ]


def test_geojson_payload_keeps_feature_and_property_ids_and_nested_values():
    rows = importer._geojson_rows(
        {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "id": "external",
                    "properties": {"feature_id": "property", "tags": ["a", "b"]},
                    "geometry": {"type": "Point", "coordinates": [1, 2]},
                }
            ],
        }
    )
    assert prepare_rows(None, rows, source_mapping(rows)) == [
        {
            "feature_id": "property",
            "feature_id_001": "external",
            "tags": '["a", "b"]',
            "g__type": "Point",
            "g__coordinates": "[1, 2]",
        }
    ]


def test_payload_preserves_missing_and_postgres_float_spelling(mock_db_connection):
    rows = [{"score": 1.0, "note": None}, {"score": 1e-8, "info": {"n": 1}}]
    with psycopg.connect(mock_db_connection) as conn, conn.cursor() as cursor:
        assert prepare_rows(cursor, rows, source_mapping(rows)) == [
            {"score": "1", "note": None},
            {"score": "1e-08", "info": '{"n": 1}'},
        ]
    assert rows[0]["score"] == 1.0
