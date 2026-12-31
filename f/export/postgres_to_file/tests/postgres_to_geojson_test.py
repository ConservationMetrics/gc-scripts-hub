import json

import pytest

from f.export.postgres_to_file.postgres_to_geojson import format_data_as_geojson, main


def test_script_e2e(pg_database, database_mock_data, tmp_path):
    asset_storage = tmp_path / "datalake/export"

    main(
        db=pg_database,
        db_table_name="comapeo_data",
        storage_path=asset_storage,
    )

    with open(asset_storage / "comapeo_data.geojson") as f:
        data = json.load(f)

        assert data["type"] == "FeatureCollection"
        assert isinstance(data["features"], list)
        for feature in data["features"]:
            assert feature["type"] == "Feature"
            assert "geometry" in feature
            assert "properties" in feature

        assert "id" not in data["features"][0]
        assert data["features"][0]["properties"]["_gc_id"] == "doc_id_1"
        assert data["features"][0]["geometry"]["coordinates"] == [151.2093, -33.8688]
        assert data["features"][0]["properties"]["project_name"] == "Forest Expedition"


def test_nonspatial_export_keeps_source_identity_separate():
    result = format_data_as_geojson((["_id", "source_id"], [("G", "11")]))
    assert result["features"] == [
        {
            "type": "Feature",
            "properties": {"_gc_id": "G", "source_id": "11"},
            "geometry": None,
        }
    ]


def test_conflicting_gc_id_rejected():
    with pytest.raises(ValueError, match="_gc_id"):
        format_data_as_geojson((["_id", "_gc_id"], []))
