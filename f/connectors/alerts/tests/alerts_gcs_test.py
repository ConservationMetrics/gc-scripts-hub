import base64
import hashlib
import json
import logging
import uuid
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import google.api_core.exceptions
import pandas as pd
import psycopg
import pytest

from f.common_logic.db_operations import USE_EXISTING_DATASET
from f.connectors.alerts.alerts_gcs import (
    _choose_latest_alerts_statistics,
    _generate_alerts_statistics_from_data,
    _get_rel_filepath,
    _is_retroactive,
    _lookup_alert_type,
    _main,
    main,
    prepare_alerts_data,
    prepare_alerts_metadata,
)

logger = logging.getLogger(__name__)

MOCK_BUCKET_NAME = "test-bucket"
assets_directory = "f/connectors/alerts/tests/assets/"


def test_prepare_alerts_metadata():
    alerts_history_csv = Path(assets_directory, "alerts_tier_history.csv")
    alerts_metadata = pd.read_csv(alerts_history_csv).to_csv(index=False)

    prepared_alerts_metadata, alert_statistics = prepare_alerts_metadata(
        alerts_metadata=alerts_metadata,
        territory_id=100,
        alerts_provider="test_provider",
        max_months_lookback=None,
    )

    # Check that alerts statistics is the latest month and year in the CSV,
    # ignoring the later tier 3 rows (03/2024 and 04/2024)
    assert alert_statistics["date"] == "2/2024"
    assert alert_statistics["total_alerts"] == "1"
    assert alert_statistics["description_alerts"] == "ghostly barrow noises"


def test_metadata_id_stability():
    alerts_history_csv = Path(assets_directory, "alerts_tier_history.csv")
    alerts_metadata = pd.read_csv(alerts_history_csv).to_csv(index=False)

    first, _ = prepare_alerts_metadata(
        alerts_metadata=alerts_metadata,
        territory_id=100,
        alerts_provider="test_provider",
        max_months_lookback=None,
    )
    second, _ = prepare_alerts_metadata(
        alerts_metadata=alerts_metadata,
        territory_id=100,
        alerts_provider="test_provider",
        max_months_lookback=None,
    )

    # Order shouldn't matter but just to be safe, sort by _id
    first_ids = sorted(r["_id"] for r in first)
    second_ids = sorted(r["_id"] for r in second)

    assert first_ids == second_ids
    assert len(set(first_ids)) == len(first_ids)  # No duplicates


def test_metadata_id_legacy_rows_unchanged_by_tier():
    """Rows imported before `tier` existed (confidence only) must keep the same
    _id, so re-syncing does not duplicate them in the metadata table."""
    alerts_history_csv = Path(assets_directory, "alerts_tier_history.csv")
    df = pd.read_csv(alerts_history_csv)
    df = df.loc[df["territory_id"] == 100]
    # Tier 3 rows are excluded from the prepared metadata
    df = df.loc[~df["tier"].astype(str).str.startswith("3")]

    prepared, _ = prepare_alerts_metadata(
        alerts_metadata=df.to_csv(index=False),
        territory_id=100,
        alerts_provider="test_provider",
        max_months_lookback=None,
    )
    ids = [int(row["_id"]) for row in prepared]

    # _id as computed before `tier` was added to the hash
    legacy_columns = [
        "territory_id",
        "month",
        "year",
        "description_alerts",
        "confidence",
    ]
    legacy_ids = pd.util.hash_pandas_object(
        df[legacy_columns].sort_index(axis=1), index=False
    ).tolist()

    has_tier = df["tier"].notna().tolist()
    assert any(has_tier) and not all(has_tier), "Fixture needs both row kinds"

    for new_id, legacy_id, row_has_tier in zip(ids, legacy_ids, has_tier):
        if row_has_tier:
            # Tier rows include `tier` in the hash
            assert new_id != legacy_id
        else:
            # Legacy rows keep their original _id
            assert new_id == legacy_id


@pytest.mark.parametrize(
    "value, expected",
    [
        ("001", "gold_mining"),
        ("002", "roads"),
        ("003", "logs"),
        (" 001 ", "gold_mining"),
        ("999", "999"),  # unknown codes pass through unchanged
        ("illegal_fishing", "illegal_fishing"),  # names pass through unchanged
        (None, None),
    ],
)
def test_lookup_alert_type(value, expected):
    assert _lookup_alert_type(value) == expected


def test_prepare_alerts_data_maps_alert_type_codes(tmp_path):
    file_path = Path(assets_directory, "alert_type_codes.geojson")
    prepared, statistics = prepare_alerts_data(
        local_directory=tmp_path,
        geojson_files=[str(file_path)],
        alerts_provider="test_provider",
    )

    alert_types = {row["alert_id"][-2:]: row["alert_type"] for row in prepared}
    assert alert_types == {
        "a1": "gold_mining",
        "a2": "roads",
        "a3": "logs",
        "a4": "999",
        "a5": "illegal_fishing",
        "a6": None,
    }

    # Statistics use the mapped names
    assert statistics["description_alerts"] == (
        "999, gold mining, illegal fishing, logs, roads"
    )


def test_alert_id_generation(tmp_path):
    file_path = Path(assets_directory, "alert_202309900112345671.geojson")
    geojson_files = [str(file_path)]
    prepared, _ = prepare_alerts_data(
        local_directory=tmp_path,
        geojson_files=geojson_files,
        alerts_provider="test_provider",
    )

    assert len(prepared) > 0
    for row in prepared:
        assert "_id" in row
        uuid.UUID(row["_id"])  # will raise ValueError if invalid

    # Fixture uses tier_validation; confidence is omitted
    assert prepared[0]["tier_validation"] == 2
    assert prepared[0]["confidence"] is None


def test_geometry_collection_validation(tmp_path):
    """Test that GeometryCollection geometries raise ValueError."""
    # Create a temporary GeoJSON file with GeometryCollection
    geojson_with_geometry_collection = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "geometry": {
                    "type": "GeometryCollection",
                    "geometries": [
                        {
                            "type": "LineString",
                            "coordinates": [
                                [-100.11945344942263, 25.327808970020767],
                                [-100.11954328095104, 25.327808970020767],
                            ],
                        },
                        {
                            "type": "Polygon",
                            "coordinates": [
                                [
                                    [-100.11945344942263, 25.327808970020767],
                                    [-100.11945344942263, 25.328078464606003],
                                    [-100.11954328095104, 25.328078464606003],
                                    [-100.11954328095104, 25.327808970020767],
                                    [-100.11945344942263, 25.327808970020767],
                                ]
                            ],
                        },
                    ],
                },
                "id": "-123456+78910",
                "properties": {"alert_id": "test_alert_123", "territory_id": 100},
            }
        ],
    }

    # Write the test GeoJSON to a temporary file
    test_file = tmp_path / "test_geometry_collection.geojson"
    with open(test_file, "w") as f:
        import json

        json.dump(geojson_with_geometry_collection, f)

    geojson_files = [str(test_file)]

    # Test that ValueError is raised
    with pytest.raises(
        ValueError, match="GeometryCollection geometries are not supported"
    ):
        prepare_alerts_data(
            local_directory=tmp_path,
            geojson_files=geojson_files,
            alerts_provider="test_provider",
        )


@pytest.fixture
def mock_alerts_storage_client(gcs_emulator_client):
    """Client to a mocked Google Cloud Storage account full of alerts"""
    storage_client = gcs_emulator_client

    try:
        bucket = storage_client.create_bucket(MOCK_BUCKET_NAME)
    except google.api_core.exceptions.Conflict:
        logger.warning("Bucket already exists. Attempting to get existing bucket.")
        bucket = storage_client.bucket(MOCK_BUCKET_NAME)

    def _upload_blob(bucket, source_file_name, destination_blob_name):
        blob = bucket.blob(destination_blob_name)
        blob.upload_from_filename(source_file_name)
        logger.info(f"Uploaded {source_file_name} -> {destination_blob_name}")

    # Upload test files to the emulator
    alerts_filenames = [
        "alerts_tier_history.csv",
        "100/vector/2023/09/alert_202309900112345671.geojson",
        "100/vector/2023/09/100_tier3_2023_09.geojson",
        "100/raster/2023/09/S2_T0_tier3_2023_09.tif",
        "100/raster/2023/09/S1_T0_202309900112345671.tif",
        "100/raster/2023/09/S1_T1_202309900112345671.tif",
        "100/raster/2023/09/S2_T0_202309900112345671.tif",
        "100/raster/2023/09/S2_T1_202309900112345671.tif",
    ]
    for filename in alerts_filenames:
        source_path = Path(assets_directory) / Path(filename).name
        _upload_blob(bucket, source_path, filename)

    yield storage_client


def test_script_e2e(pg_database, mock_alerts_storage_client, tmp_path):
    asset_storage = tmp_path / "datalake"

    alerts_metadata = _main(
        storage_client=mock_alerts_storage_client,
        alerts_bucket=MOCK_BUCKET_NAME,
        alerts_provider="test_provider",
        territory_id=100,
        db=pg_database,
        db_table_name="fake_alerts",
        destination_path=asset_storage,
        max_months_lookback=None,
    )

    # Alerts are written to a SQL Table
    with psycopg.connect(autocommit=True, **pg_database) as conn:
        with conn.cursor() as cursor:
            cursor.execute("SELECT COUNT(*) FROM fake_alerts")
            assert cursor.fetchone()[0] == 1  # Length of assets/alerts.geojson

            # Tier 3 alerts are not written to the DB
            cursor.execute(
                "SELECT COUNT(*) FROM fake_alerts WHERE alert_id LIKE '%TIER3%'"
            )
            assert cursor.fetchone()[0] == 0

    # ...but the tier 3 GeoJSON is still downloaded, into the month directory
    assert (asset_storage / "100/2023/09/100_tier3_2023_09.geojson").exists()
    # Tier 3 images are not downloaded at all
    assert not list(asset_storage.rglob("*tier3*.tif"))
    assert not list(asset_storage.rglob("*tier3*.jpg"))

    with psycopg.connect(autocommit=True, **pg_database) as conn:
        with conn.cursor() as cursor:

            # Check that the _id field is a valid UUID
            cursor.execute("SELECT _id FROM fake_alerts")
            _id = cursor.fetchone()[0]
            # psycopg3 returns UUID columns as uuid.UUID objects directly
            assert isinstance(_id, uuid.UUID)

            # Check that the _id field is unique
            cursor.execute("SELECT _id FROM fake_alerts")
            ids = [row[0] for row in cursor.fetchall()]
            assert len(ids) == len(set(ids)), "Duplicate _id values found in alerts"

            # Schema assertions for alerts table
            cursor.execute("SELECT * FROM fake_alerts LIMIT 1")
            alerts_desc = [col.name for col in cursor.description]
            expected_alerts_fields = {
                "_id",
                "alert_id",
                "alert_type",
                "area_alert_ha",
                "basin_id",
                "confidence",
                "count",
                "date_end_t0",
                "date_end_t1",
                "date_start_t0",
                "date_start_t1",
                "label",
                "month_detec",
                "sat_detect_prefix",
                "sat_viz_prefix",
                "satellite",
                "territory_id",
                "territory_name",
                "tier_validation",
                "year_detec",
                "day_detec",
                "length_alert_km",
                "g__type",
                "g__coordinates",
                "data_source",
                "source_file_name",
            }
            assert expected_alerts_fields.issubset(set(alerts_desc)), (
                f"Missing fields in alerts table: {expected_alerts_fields - set(alerts_desc)}"
            )

            # Check that the _id field is unique in the metadata table
            cursor.execute("SELECT _id FROM fake_alerts__metadata")
            ids = [row[0] for row in cursor.fetchall()]
            assert len(ids) == len(set(ids)), "Duplicate _id values found in metadata"

            # Count of unique rows in alerts_tier_history.csv based on UUID
            cursor.execute("SELECT COUNT(*) FROM fake_alerts__metadata")
            assert cursor.fetchone()[0] == 8

            # Schema assertions for metadata table
            cursor.execute("SELECT * FROM fake_alerts__metadata LIMIT 1")
            metadata_desc = [col.name for col in cursor.description]
            expected_metadata_fields = {
                "_id",
                "confidence",
                "description_alerts",
                "month",
                "territory_id",
                "tier",
                "total_alerts",
                "type_alert",
                "year",
                "data_source",
            }
            assert expected_metadata_fields.issubset(set(metadata_desc)), (
                f"Missing fields in metadata table: {expected_metadata_fields - set(metadata_desc)}"
            )

            # Ensure that both types of alerts are present for the month of 09/2023
            cursor.execute(
                "SELECT COUNT(*) FROM fake_alerts__metadata WHERE year = 2023 AND month = 9 AND description_alerts = 'ghostly_barrow_noises'"
            )
            assert cursor.fetchone()[0] == 1
            cursor.execute(
                "SELECT COUNT(*) FROM fake_alerts__metadata WHERE year = 2023 AND month = 9 AND description_alerts = 'unexpected_carrot_theft'"
            )
            assert cursor.fetchone()[0] == 1

            # Ensure that for month of 01/2024, there are two rows with different confidence levels
            cursor.execute(
                "SELECT COUNT(*) FROM fake_alerts__metadata WHERE year = 2024 AND month = 1 AND confidence = 1"
            )
            assert cursor.fetchone()[0] == 1
            cursor.execute(
                "SELECT COUNT(*) FROM fake_alerts__metadata WHERE year = 2024 AND month = 1 AND confidence = 0"
            )
            assert cursor.fetchone()[0] == 1

            # Check that the confidence field is NULL if it is not defined in the CSV
            cursor.execute(
                "SELECT confidence, tier FROM fake_alerts__metadata WHERE year = 2022 AND month = 12"
            )  # This row has neither confidence nor tier
            assert cursor.fetchone() == (None, None)

            # November 2023 uses tier and omits the deprecated confidence field
            cursor.execute(
                "SELECT confidence, tier FROM fake_alerts__metadata WHERE year = 2023 AND month = 11"
            )
            assert cursor.fetchone() == (None, 2.0)

            # Tier 3 rows (3, 3A, 3B) are excluded from the metadata table
            cursor.execute(
                "SELECT COUNT(*) FROM fake_alerts__metadata WHERE year = 2024 AND month IN (3, 4)"
            )
            assert cursor.fetchone()[0] == 0

            # Confidence rows do not pick up a tier
            cursor.execute(
                "SELECT tier FROM fake_alerts__metadata WHERE year = 2024 AND month = 1 AND confidence = 1"
            )
            assert cursor.fetchone()[0] is None

            # GeoJSON fixture uses tier_validation and omits confidence
            cursor.execute(
                "SELECT confidence, tier_validation FROM fake_alerts WHERE alert_id = '20230990011234567181'"
            )
            assert cursor.fetchone() == (None, 2.0)

            # Check that there is no __columns table created
            cursor.execute(
                "SELECT * FROM information_schema.tables WHERE table_name = 'fake_alerts__columns'"
            )
            assert cursor.fetchone() is None

    # GeoJSON is saved to disk
    assert (
        asset_storage
        / "100/2023/09/202309900112345671/alert_202309900112345671.geojson"
    ).exists()

    # Rasters are saved to disk
    for basename in (
        "S1_T0_202309900112345671",
        "S1_T1_202309900112345671",
        "S2_T0_202309900112345671",
        "S2_T1_202309900112345671",
    ):
        # file naming format: <territory_id>/<year_detec>/<month_detec>/<alert_id>/images/<filename>.tif
        assert (
            asset_storage / "100/2023/09/202309900112345671/images" / f"{basename}.tif"
        ).exists()
        # Attachments are also converted to JPG
        assert (
            asset_storage / "100/2023/09/202309900112345671/images" / f"{basename}.jpg"
        ).exists()

    # Alerts metadata is not saved to disk
    assert not (asset_storage / "alerts_tier_history.csv").exists()

    # Check that the alerts metadata is returned by the script. The unit test for prepare_alerts_metadata()
    # checks the correctness of the metadata, so here we just check that it is not None
    assert alerts_metadata is not None

    # Now, let's run the script again to check if alerts_metadata is returned (it should be None,
    # since no new alerts data or metadata has been inserted into the database)
    alerts_metadata = _main(
        storage_client=mock_alerts_storage_client,
        alerts_bucket=MOCK_BUCKET_NAME,
        alerts_provider="test_provider",
        territory_id=100,
        db=pg_database,
        db_table_name="fake_alerts",
        destination_path=asset_storage,
        max_months_lookback=None,
    )

    assert alerts_metadata is None


def test_file_update_logic(pg_database, mock_alerts_storage_client, tmp_path):
    asset_storage = tmp_path / "datalake"
    asset_storage.mkdir(parents=True, exist_ok=True)

    _main(
        storage_client=mock_alerts_storage_client,
        alerts_bucket=MOCK_BUCKET_NAME,
        alerts_provider="test_provider",
        territory_id=100,
        db=pg_database,
        db_table_name="fake_alerts",
        destination_path=asset_storage,
        max_months_lookback=None,
    )

    tif_file_path = (
        asset_storage
        / "100/2023/09/202309900112345671/images/S1_T0_202309900112345671.tif"
    )

    _main(
        storage_client=mock_alerts_storage_client,
        alerts_bucket=MOCK_BUCKET_NAME,
        alerts_provider="test_provider",
        territory_id=100,
        db=pg_database,
        db_table_name="fake_alerts",
        destination_path=asset_storage,
        max_months_lookback=None,
    )

    # Check that the file MD5 hash has not changed, since the file was not updated
    with open(tif_file_path, "rb") as f:
        local_md5_hash = hashlib.md5(f.read()).hexdigest()

    bucket = mock_alerts_storage_client.bucket(MOCK_BUCKET_NAME)
    blob = bucket.blob("100/raster/2023/09/S1_T0_202309900112345671.tif")
    blob.reload()
    gcs_md5_hash_base64 = blob.md5_hash

    gcs_md5_hash = base64.b64decode(gcs_md5_hash_base64).hex()

    assert local_md5_hash == gcs_md5_hash

    # Simulate an update to the blob on GCS by uploading a new version
    new_content = b"Updated content to simulate a blob update."
    blob.upload_from_string(new_content)

    _main(
        storage_client=mock_alerts_storage_client,
        alerts_bucket=MOCK_BUCKET_NAME,
        alerts_provider="test_provider",
        territory_id=100,
        db=pg_database,
        db_table_name="fake_alerts",
        destination_path=asset_storage,
        max_months_lookback=None,
    )

    # Now, the file MD5 hash should have changed, since the file was updated
    with open(tif_file_path, "rb") as f:
        updated_md5_hash = hashlib.md5(f.read()).hexdigest()

    blob.reload()
    updated_gcs_md5_hash_base64 = blob.md5_hash

    updated_gcs_md5_hash = base64.b64decode(updated_gcs_md5_hash_base64).hex()

    assert updated_md5_hash == updated_gcs_md5_hash


@pytest.fixture
def mock_alerts_storage_client_metadata_only(gcs_emulator_client):
    """Client to a mocked Google Cloud Storage account with only metadata, no files for territory 100"""
    storage_client = gcs_emulator_client

    try:
        bucket = storage_client.create_bucket(MOCK_BUCKET_NAME)
    except google.api_core.exceptions.Conflict:
        logger.warning("Bucket already exists. Attempting to get existing bucket.")
        bucket = storage_client.bucket(MOCK_BUCKET_NAME)

    def _upload_blob(bucket, source_file_name, destination_blob_name):
        blob = bucket.blob(destination_blob_name)
        blob.upload_from_filename(source_file_name)
        logger.info(f"Uploaded {source_file_name} -> {destination_blob_name}")

    # Upload only metadata file - no files for territory 100
    alerts_filenames = [
        "alerts_tier_history.csv",
    ]
    for filename in alerts_filenames:
        source_path = Path(assets_directory) / Path(filename).name
        _upload_blob(bucket, source_path, filename)

    yield storage_client


def test_metadata_only_scenario(
    pg_database, mock_alerts_storage_client_metadata_only, tmp_path
):
    """Test scenario where there are no files for territory_id but metadata exists"""
    asset_storage = tmp_path / "datalake"

    # This should not raise an assertion error even though no files exist for territory 100
    # because metadata exists for territory 100 in alerts_tier_history.csv
    alerts_metadata = _main(
        storage_client=mock_alerts_storage_client_metadata_only,
        alerts_bucket=MOCK_BUCKET_NAME,
        alerts_provider="test_provider",
        territory_id=100,
        db=pg_database,
        db_table_name="fake_alerts_metadata_only",
        destination_path=asset_storage,
        max_months_lookback=None,
    )

    # Check that metadata was written to the database
    with psycopg.connect(autocommit=True, **pg_database) as conn:
        with conn.cursor() as cursor:
            # Check that metadata table was created and has data
            cursor.execute("SELECT COUNT(*) FROM fake_alerts_metadata_only__metadata")
            metadata_count = cursor.fetchone()[0]
            assert metadata_count > 0, "Metadata should be written to database"

            # Check that alerts table was created but is empty (no files to process)
            cursor.execute("SELECT COUNT(*) FROM fake_alerts_metadata_only")
            alerts_count = cursor.fetchone()[0]
            assert alerts_count == 0, (
                "Alerts table should be empty since no files exist"
            )

    # Check that alerts metadata is returned (not None)
    assert alerts_metadata is not None


def test_no_files_no_metadata_scenario(
    pg_database, mock_alerts_storage_client_metadata_only, tmp_path
):
    """Test scenario where there are no files and no metadata for territory_id - should raise assertion error"""
    asset_storage = tmp_path / "datalake"

    # This should raise an assertion error because no files exist for territory 999
    # and no metadata exists for territory 999 in alerts_tier_history.csv
    with pytest.raises(
        AssertionError,
        match="No files found to download.*and no metadata found for territory_id 999",
    ):
        _main(
            storage_client=mock_alerts_storage_client_metadata_only,
            alerts_bucket=MOCK_BUCKET_NAME,
            alerts_provider="test_provider",
            territory_id=999,
            db=pg_database,
            db_table_name="fake_alerts_no_data",
            destination_path=asset_storage,
            max_months_lookback=None,
        )


@patch("f.common_logic.date_utils.datetime")
def test_max_months_lookback_alerts_data_filtering(mock_datetime, tmp_path):
    """Test that max_months_lookback correctly filters alert files by date"""
    # Mock current date to October 2025
    mock_datetime.now.return_value = datetime(2025, 10, 15)

    # Create test GeoJSON files with different dates
    test_geojson = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": [0, 0]},
                "properties": {"id": "test_alert_123", "territory_id": 100},
            }
        ],
    }

    # Old alert from 2023
    old_file = tmp_path / "alert_old.geojson"
    old_file.write_text(str(test_geojson).replace("'", '"'))

    # Recent alert from 2025
    recent_file = tmp_path / "alert_recent.geojson"
    recent_file.write_text(
        str(test_geojson).replace("test_alert_123", "test_alert_456").replace("'", '"')
    )

    # No lookback - process all files
    all_files = [str(old_file), str(recent_file)]
    prepared_all, _ = prepare_alerts_data(
        local_directory=tmp_path,
        geojson_files=all_files,
        alerts_provider="test_provider",
    )
    assert len(prepared_all) == 2

    # With lookback, we'd need to filter files before calling prepare_alerts_data
    # This test verifies that prepare_alerts_data itself processes what it's given
    recent_only = [str(recent_file)]
    prepared_filtered, _ = prepare_alerts_data(
        local_directory=tmp_path,
        geojson_files=recent_only,
        alerts_provider="test_provider",
    )
    assert len(prepared_filtered) == 1
    assert prepared_filtered[0]["alert_id"] == "test_alert_456"


@patch("f.common_logic.date_utils.datetime")
def test_max_months_lookback_metadata_filtering(mock_datetime):
    """Test that max_months_lookback correctly filters metadata by date"""
    # Mock current date to October 2025
    mock_datetime.now.return_value = datetime(2025, 10, 15)

    # Create test data: old (2023) and recent (2025)
    test_df = pd.DataFrame(
        {
            "territory_id": [100, 100, 100],
            "type_alert": ["001", "001", "002"],
            "month": [9, 10, 10],
            "year": [2023, 2025, 2025],
            "total_alerts": [10, 20, 30],
            "description_alerts": ["old_alert", "recent_alert_1", "recent_alert_2"],
            "confidence": [1.0, 1.0, None],
            "tier": [None, None, 2],
        }
    )
    alerts_metadata = test_df.to_csv(index=False)

    # No lookback - get all data
    prepared_all, _ = prepare_alerts_metadata(
        alerts_metadata=alerts_metadata,
        territory_id=100,
        alerts_provider="test_provider",
        max_months_lookback=None,
    )
    assert len(prepared_all) == 3

    # 6 months lookback - should exclude 2023 data
    prepared_filtered, _ = prepare_alerts_metadata(
        alerts_metadata=alerts_metadata,
        territory_id=100,
        alerts_provider="test_provider",
        max_months_lookback=6,
    )
    assert len(prepared_filtered) == 2
    descriptions = {row["description_alerts"] for row in prepared_filtered}
    assert "old_alert" not in descriptions
    assert "recent_alert_1" in descriptions


@patch("f.common_logic.date_utils.datetime")
def test_max_months_lookback_e2e(
    mock_datetime, pg_database, mock_alerts_storage_client, tmp_path
):
    """Test that max_months_lookback filters out old files and metadata in E2E flow"""
    # Mock current date to October 2025
    mock_datetime.now.return_value = datetime(2025, 10, 15)

    asset_storage = tmp_path / "datalake"

    # Mock data is from 2023/09 - use 1 month lookback to filter everything
    result = _main(
        storage_client=mock_alerts_storage_client,
        alerts_bucket=MOCK_BUCKET_NAME,
        alerts_provider="test_provider",
        territory_id=100,
        db=pg_database,
        db_table_name="fake_alerts_filtered",
        destination_path=asset_storage,
        max_months_lookback=1,
    )

    # Should return None since all data was filtered
    assert result is None

    # Verify both tables are empty
    with psycopg.connect(autocommit=True, **pg_database) as conn:
        with conn.cursor() as cursor:
            cursor.execute("SELECT COUNT(*) FROM fake_alerts_filtered")
            assert cursor.fetchone()[0] == 0

            cursor.execute("SELECT COUNT(*) FROM fake_alerts_filtered__metadata")
            assert cursor.fetchone()[0] == 0


def test_generate_alerts_statistics_from_data():
    """Test that _generate_alerts_statistics_from_data correctly generates statistics."""
    # Test with valid data (no day_detec — day should be absent from stats)
    prepared_data = [
        {
            "alert_id": "alert_1",
            "month_detec": "9",
            "year_detec": "2023",
            "alert_type": "deforestation",
        },
        {
            "alert_id": "alert_2",
            "month_detec": "9",
            "year_detec": "2023",
            "alert_type": "mining",
        },
        {
            "alert_id": "alert_3",
            "month_detec": "10",
            "year_detec": "2023",
            "alert_type": "deforestation",
        },
    ]

    stats = _generate_alerts_statistics_from_data(prepared_alerts_data=prepared_data)

    assert stats is not None
    assert stats["total_alerts"] == "1"  # Only 1 alert in latest month (10/2023)
    assert stats["date"] == "10/2023"
    assert stats["description_alerts"] == "deforestation"

    # Test with no data
    assert _generate_alerts_statistics_from_data(prepared_alerts_data=[]) is None

    # Test with multiple alert types in latest month
    prepared_data_multi = [
        {
            "alert_id": "alert_1",
            "month_detec": "10",
            "year_detec": "2023",
            "alert_type": "deforestation",
        },
        {
            "alert_id": "alert_2",
            "month_detec": "10",
            "year_detec": "2023",
            "alert_type": "illegal_mining",
        },
    ]

    stats_multi = _generate_alerts_statistics_from_data(
        prepared_alerts_data=prepared_data_multi
    )
    assert stats_multi["total_alerts"] == "2"
    assert stats_multi["date"] == "10/2023"
    assert "deforestation" in stats_multi["description_alerts"]
    assert "illegal mining" in stats_multi["description_alerts"]

    # Test with day_detec present — day should appear in stats
    prepared_data_with_day = [
        {
            "alert_id": "alert_1",
            "month_detec": "9",
            "year_detec": "2023",
            "day_detec": "10",
            "alert_type": "deforestation",
        },
        {
            "alert_id": "alert_2",
            "month_detec": "9",
            "year_detec": "2023",
            "day_detec": "25",
            "alert_type": "deforestation",
        },
    ]

    stats_with_day = _generate_alerts_statistics_from_data(
        prepared_alerts_data=prepared_data_with_day
    )
    assert stats_with_day is not None
    assert stats_with_day["date"] == "25/9/2023"

    # Zero-padded months (as the provider sends them) are counted
    prepared_data_padded = [
        {
            "alert_id": "alert_1",
            "month_detec": "09",
            "year_detec": "2023",
            "day_detec": "15",
            "alert_type": "deforestation",
        },
        {
            "alert_id": "alert_2",
            "month_detec": "9",
            "year_detec": "2023",
            "alert_type": "deforestation",
        },
    ]
    stats_padded = _generate_alerts_statistics_from_data(
        prepared_alerts_data=prepared_data_padded
    )
    assert stats_padded["total_alerts"] == "2"
    assert stats_padded["date"] == "15/9/2023"


def test_choose_latest_alerts_statistics():
    """Test that _choose_latest_alerts_statistics correctly chooses the winning statistics."""
    # Both None
    assert (
        _choose_latest_alerts_statistics(
            alerts_statistics_from_metadata=None, alerts_statistics_from_data=None
        )
        is None
    )

    # Only metadata (MM/YYYY format)
    metadata_stats = {
        "total_alerts": "5",
        "date": "10/2023",
        "description_alerts": "test",
    }
    assert (
        _choose_latest_alerts_statistics(
            alerts_statistics_from_metadata=metadata_stats,
            alerts_statistics_from_data=None,
        )
        == metadata_stats
    )

    # Only data (DD/MM/YYYY format)
    data_stats = {
        "total_alerts": "3",
        "date": "15/11/2023",
        "description_alerts": "other",
    }
    assert (
        _choose_latest_alerts_statistics(
            alerts_statistics_from_metadata=None, alerts_statistics_from_data=data_stats
        )
        == data_stats
    )

    # Data is newer - should choose data
    metadata_older = {
        "total_alerts": "5",
        "date": "10/2023",
        "description_alerts": "test",
    }
    data_newer = {
        "total_alerts": "3",
        "date": "11/2023",
        "description_alerts": "other",
    }
    result = _choose_latest_alerts_statistics(
        alerts_statistics_from_metadata=metadata_older,
        alerts_statistics_from_data=data_newer,
    )
    assert result == data_newer

    # Same month/year - should choose metadata
    metadata_same = {
        "total_alerts": "5",
        "date": "10/2023",
        "description_alerts": "test",
    }
    data_same = {
        "total_alerts": "3",
        "date": "10/2023",
        "description_alerts": "other",
    }
    result = _choose_latest_alerts_statistics(
        alerts_statistics_from_metadata=metadata_same,
        alerts_statistics_from_data=data_same,
    )
    assert result == metadata_same

    # Metadata is newer - should choose metadata
    metadata_newer = {
        "total_alerts": "5",
        "date": "12/2023",
        "description_alerts": "test",
    }
    data_older = {
        "total_alerts": "3",
        "date": "11/2023",
        "description_alerts": "other",
    }
    result = _choose_latest_alerts_statistics(
        alerts_statistics_from_metadata=metadata_newer,
        alerts_statistics_from_data=data_older,
    )
    assert result == metadata_newer

    # DD/MM/YYYY data beats MM/YYYY metadata in the same month
    metadata_month_only = {
        "total_alerts": "5",
        "date": "10/2023",
        "description_alerts": "test",
    }
    data_with_day = {
        "total_alerts": "3",
        "date": "15/10/2023",
        "description_alerts": "other",
    }
    result = _choose_latest_alerts_statistics(
        alerts_statistics_from_metadata=metadata_month_only,
        alerts_statistics_from_data=data_with_day,
    )
    assert result == data_with_day


def test_alerts_statistics_from_both_sources(tmp_path):
    """Test that prepare_alerts_data returns correct statistics."""
    # Create a test GeoJSON file
    test_geojson = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": [0, 0]},
                "properties": {
                    "id": "test_alert_123",
                    "territory_id": 100,
                    "month_detec": "9",
                    "year_detec": "2023",
                    "alert_type": "deforestation",
                },
            },
            {
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": [1, 1]},
                "properties": {
                    "id": "test_alert_456",
                    "territory_id": 100,
                    "month_detec": "9",
                    "year_detec": "2023",
                    "alert_type": "illegal_mining",
                },
            },
        ],
    }

    test_file = tmp_path / "test_alerts.geojson"
    with open(test_file, "w") as f:
        import json

        json.dump(test_geojson, f)

    prepared_data, stats = prepare_alerts_data(
        local_directory=tmp_path,
        geojson_files=[str(test_file)],
        alerts_provider="test_provider",
    )

    # Check that data is prepared correctly
    assert len(prepared_data) == 2

    # Check that statistics are generated correctly
    assert stats is not None
    assert stats["total_alerts"] == "2"
    assert stats["date"] == "9/2023"
    assert "deforestation" in stats["description_alerts"]
    assert "illegal mining" in stats["description_alerts"]


def test_day_detec_absent_from_dataset(tmp_path):
    """Test that datasets without day_detec still work — day_detec is NULL and stats omit day."""
    test_geojson = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": [0, 0]},
                "properties": {
                    "id": "no_day_alert_1",
                    "territory_id": 100,
                    "month_detec": "3",
                    "year_detec": "2024",
                    "alert_type": "deforestation",
                },
            },
        ],
    }

    test_file = tmp_path / "no_day.geojson"
    with open(test_file, "w") as f:
        json.dump(test_geojson, f)

    prepared_data, stats = prepare_alerts_data(
        local_directory=tmp_path,
        geojson_files=[str(test_file)],
        alerts_provider="test_provider",
    )

    assert len(prepared_data) == 1
    assert prepared_data[0]["day_detec"] is None

    assert stats is not None
    assert stats["date"] == "3/2024"


def test_day_detec_present_in_dataset(tmp_path):
    """Test that datasets with day_detec populate the field and include day in stats."""
    test_geojson = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": [0, 0]},
                "properties": {
                    "id": "day_alert_1",
                    "territory_id": 100,
                    "month_detec": "3",
                    "year_detec": "2024",
                    "day_detec": "22",
                    "alert_type": "deforestation",
                },
            },
            {
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": [1, 1]},
                "properties": {
                    "id": "day_alert_2",
                    "territory_id": 100,
                    "month_detec": "3",
                    "year_detec": "2024",
                    "day_detec": "5",
                    "alert_type": "deforestation",
                },
            },
        ],
    }

    test_file = tmp_path / "with_day.geojson"
    with open(test_file, "w") as f:
        json.dump(test_geojson, f)

    prepared_data, stats = prepare_alerts_data(
        local_directory=tmp_path,
        geojson_files=[str(test_file)],
        alerts_provider="test_provider",
    )

    assert len(prepared_data) == 2
    assert prepared_data[0]["day_detec"] == "22"
    assert prepared_data[1]["day_detec"] == "5"

    assert stats is not None
    assert stats["date"] == "22/3/2024"


def test_geojson_update_logic(pg_database, mock_alerts_storage_client, tmp_path):
    """Test that updated GeoJSON changes both DB and file, while unchanged GeoJSON remains intact."""
    asset_storage = tmp_path / "datalake"

    # Add a second GeoJSON file to the bucket (unchanged control)
    bucket = mock_alerts_storage_client.bucket(MOCK_BUCKET_NAME)
    second_geojson = {
        "type": "FeatureCollection",
        "features": [
            {
                "geometry": {
                    "coordinates": [
                        [
                            [-100.5, 25.5],
                            [-100.5, 25.6],
                            [-100.6, 25.6],
                            [-100.6, 25.5],
                            [-100.5, 25.5],
                        ]
                    ],
                    "geodesic": "false",
                    "type": "Polygon",
                },
                "id": "-999888+777666",
                "properties": {
                    "alert_type": "deforestation",
                    "area_alert_ha": 10.5,
                    "basin_id": 9876543,
                    "confidence": 0.8,
                    "count": 25,
                    "date_end_t0": "2023-05-20",
                    "date_end_t1": "2023-11-20",
                    "date_start_t0": "2023-04-05",
                    "date_start_t1": "2023-11-05",
                    "grid": 7,
                    "id": "20230990099887766",
                    "label": 3,
                    "month_detec": "09",
                    "sat_detect_prefix": "S2",
                    "sat_viz_prefix": "S1",
                    "satellite": "COPERNICUS/S2",
                    "territory_id": 100,
                    "territory_name": "imaginary_place",
                    "year_detec": "2023",
                },
                "type": "Feature",
            }
        ],
    }
    blob_second = bucket.blob("100/vector/2023/09/alert_20230990099887766.geojson")
    blob_second.upload_from_string(json.dumps(second_geojson))

    # First run: initial sync (both files)
    _main(
        storage_client=mock_alerts_storage_client,
        alerts_bucket=MOCK_BUCKET_NAME,
        alerts_provider="test_provider",
        territory_id=100,
        db=pg_database,
        db_table_name="fake_alerts_geojson_update",
        destination_path=asset_storage,
        max_months_lookback=None,
    )

    # Verify initial data for FIRST alert in DB
    with psycopg.connect(autocommit=True, **pg_database) as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                "SELECT area_alert_ha, confidence, tier_validation, alert_type FROM fake_alerts_geojson_update "
                "WHERE alert_id = '20230990011234567181'"
            )
            result = cursor.fetchone()
            assert result is not None, "First alert record should exist in DB"
            original_area, original_confidence, original_tier, original_alert_type = (
                result
            )
            assert original_area == 2.345
            assert original_confidence is None
            assert original_tier == 2.0
            assert original_alert_type == "illegal_fishing"

            # Verify initial data for SECOND alert in DB (deprecated confidence, no tier)
            cursor.execute(
                "SELECT area_alert_ha, confidence, tier_validation, alert_type FROM fake_alerts_geojson_update "
                "WHERE alert_id = '20230990099887766'"
            )
            result = cursor.fetchone()
            assert result is not None, "Second alert record should exist in DB"
            (
                second_original_area,
                second_original_confidence,
                second_original_tier,
                second_original_alert_type,
            ) = result
            assert second_original_area == 10.5
            assert second_original_confidence == 0.8
            assert second_original_tier is None
            assert second_original_alert_type == "deforestation"

    # Verify initial FIRST GeoJSON file exists locally
    geojson_file_path = (
        asset_storage
        / "100/2023/09/202309900112345671/alert_202309900112345671.geojson"
    )
    assert geojson_file_path.exists(), "First GeoJSON file should exist locally"

    with open(geojson_file_path, "r") as f:
        original_geojson = json.load(f)
        original_feature = original_geojson["features"][0]
        assert original_feature["properties"]["area_alert_ha"] == 2.345
        assert "confidence" not in original_feature["properties"]
        assert original_feature["properties"]["tier_validation"] == 2
        assert original_feature["properties"]["alert_type"] == "illegal_fishing"

    # Verify initial SECOND GeoJSON file exists locally
    second_geojson_file_path = (
        asset_storage / "100/2023/09/20230990099887766/alert_20230990099887766.geojson"
    )
    assert second_geojson_file_path.exists(), "Second GeoJSON file should exist locally"

    with open(second_geojson_file_path, "r") as f:
        second_original_geojson = json.load(f)
        second_original_feature = second_original_geojson["features"][0]
        assert second_original_feature["properties"]["area_alert_ha"] == 10.5
        assert second_original_feature["properties"]["confidence"] == 0.8
        assert "tier_validation" not in second_original_feature["properties"]
        assert second_original_feature["properties"]["alert_type"] == "deforestation"

    # Store the second file's modification time
    second_file_mtime_before = second_geojson_file_path.stat().st_mtime

    # Modify ONLY the FIRST GeoJSON in GCS (simulate upstream change)
    blob = bucket.blob("100/vector/2023/09/alert_202309900112345671.geojson")

    # Download current content, modify it, and re-upload
    geojson_content = json.loads(blob.download_as_text())
    geojson_content["features"][0]["properties"]["area_alert_ha"] = 5.678
    geojson_content["features"][0]["properties"]["tier_validation"] = 4
    geojson_content["features"][0]["properties"]["alert_type"] = "illegal_mining"

    blob.upload_from_string(json.dumps(geojson_content))

    # Second run: should detect change in first file and update it, but leave second file unchanged
    _main(
        storage_client=mock_alerts_storage_client,
        alerts_bucket=MOCK_BUCKET_NAME,
        alerts_provider="test_provider",
        territory_id=100,
        db=pg_database,
        db_table_name="fake_alerts_geojson_update",
        destination_path=asset_storage,
        max_months_lookback=None,
    )

    # Verify FIRST DB record was updated
    with psycopg.connect(autocommit=True, **pg_database) as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                "SELECT area_alert_ha, confidence, tier_validation, alert_type FROM fake_alerts_geojson_update "
                "WHERE alert_id = '20230990011234567181'"
            )
            result = cursor.fetchone()
            assert result is not None, "First alert record should still exist in DB"
            updated_area, updated_confidence, updated_tier, updated_alert_type = result
            assert updated_area == 5.678, "DB area_alert_ha should be updated"
            assert updated_confidence is None, "DB confidence should stay unset"
            assert updated_tier == 4.0, "DB tier_validation should be updated"
            assert updated_alert_type == "illegal_mining", (
                "DB alert_type should be updated"
            )

            # Verify SECOND DB record was NOT changed
            cursor.execute(
                "SELECT area_alert_ha, confidence, tier_validation, alert_type FROM fake_alerts_geojson_update "
                "WHERE alert_id = '20230990099887766'"
            )
            result = cursor.fetchone()
            assert result is not None, "Second alert record should still exist in DB"
            second_area, second_confidence, second_tier, second_alert_type = result
            assert second_area == 10.5, (
                "Second alert area_alert_ha should remain unchanged"
            )
            assert second_confidence == 0.8, (
                "Second alert confidence should remain unchanged"
            )
            assert second_tier is None, (
                "Second alert tier_validation should remain unset"
            )
            assert second_alert_type == "deforestation", (
                "Second alert type should remain unchanged"
            )

    # Verify local FIRST GeoJSON file was updated
    with open(geojson_file_path, "r") as f:
        updated_geojson = json.load(f)
        updated_feature = updated_geojson["features"][0]
        assert updated_feature["properties"]["area_alert_ha"] == 5.678, (
            "Local GeoJSON area_alert_ha should be updated"
        )
        assert "confidence" not in updated_feature["properties"], (
            "Local GeoJSON confidence should stay omitted"
        )
        assert updated_feature["properties"]["tier_validation"] == 4, (
            "Local GeoJSON tier_validation should be updated"
        )
        assert updated_feature["properties"]["alert_type"] == "illegal_mining", (
            "Local GeoJSON alert_type should be updated"
        )

    # Verify local SECOND GeoJSON file was NOT updated
    second_file_mtime_after = second_geojson_file_path.stat().st_mtime
    assert second_file_mtime_before == second_file_mtime_after, (
        "Second GeoJSON file should not have been modified"
    )

    with open(second_geojson_file_path, "r") as f:
        second_unchanged_geojson = json.load(f)
        second_unchanged_feature = second_unchanged_geojson["features"][0]
        assert second_unchanged_feature["properties"]["area_alert_ha"] == 10.5, (
            "Second GeoJSON area_alert_ha should remain unchanged"
        )
        assert second_unchanged_feature["properties"]["confidence"] == 0.8, (
            "Second GeoJSON confidence should remain unchanged"
        )
        assert "tier_validation" not in second_unchanged_feature["properties"], (
            "Second GeoJSON tier_validation should remain omitted"
        )
        assert (
            second_unchanged_feature["properties"]["alert_type"] == "deforestation"
        ), "Second GeoJSON alert_type should remain unchanged"


def test_use_existing_dataset_requires_a_real_table(pg_database):
    with pytest.raises(ValueError, match="does not exist"):
        main(
            gcp_service_acct={},
            alerts_bucket="bucket",
            alerts_provider="provider",
            territory_id=1,
            db=pg_database,
            destination_action=USE_EXISTING_DATASET,
            existing_db_table_name="missing_dataset",
        )


# --- Retroactive (RT_) alerts ---

RT_ALERT_ID = "202308900155555551"
RT_GCS_FILES = {
    # GCS path -> fixture to copy
    f"100/vector/2023/08/RT_{RT_ALERT_ID}.geojson": None,
    f"100/raster/2023/08/S1_T0_RT_{RT_ALERT_ID}.tif": "S1_T0_202309900112345671.tif",
    f"100/raster/2023/08/S1_T1_RT_{RT_ALERT_ID}.tif": "S1_T1_202309900112345671.tif",
    f"100/raster/2023/08/S2_T0_RT_{RT_ALERT_ID}.tiff": "S2_T0_202309900112345671.tif",
    f"100/raster/2023/08/S2_T1_RT_{RT_ALERT_ID}.tiff": "S2_T1_202309900112345671.tif",
}


def _retroactive_geojson(alert_id=RT_ALERT_ID, month="08", year="2023"):
    """The fixture alert, recast as a retroactive alert from an earlier month."""
    with open(Path(assets_directory, "alert_202309900112345671.geojson")) as f:
        geojson = json.load(f)
    props = geojson["features"][0]["properties"]
    props["id"] = alert_id
    props["month_detec"] = month
    props["year_detec"] = year
    return geojson


def _upload_retroactive_alerts(storage_client):
    bucket = storage_client.bucket(MOCK_BUCKET_NAME)
    for blob_name, fixture in RT_GCS_FILES.items():
        blob = bucket.blob(blob_name)
        if fixture is None:
            blob.upload_from_string(json.dumps(_retroactive_geojson()))
        else:
            blob.upload_from_filename(Path(assets_directory, fixture))


@pytest.mark.parametrize(
    "filename, expected",
    [
        (f"RT_{RT_ALERT_ID}.geojson", True),
        (f"S2_T1_RT_{RT_ALERT_ID}.tif", True),
        (f"S2_T0_RT_{RT_ALERT_ID}.tiff", True),
        (f"S2_T0_RT_{RT_ALERT_ID}.jpg", True),
        (f"/datalake/100/2023/08/RT_{RT_ALERT_ID}/RT_{RT_ALERT_ID}.geojson", True),
        (f"RT_{RT_ALERT_ID}", True),  # a bare alert ID
        ("alert_202309900112345671.geojson", False),
        ("S2_T1_202309900112345671.tif", False),
        ("100_tier3_2023_09.geojson", False),
        ("202309900112345671", False),
    ],
)
def test_is_retroactive(filename, expected):
    assert _is_retroactive(filename) is expected


@pytest.mark.parametrize(
    "filename, expected",
    [
        (f"RT_{RT_ALERT_ID}.geojson", f"100/2023/08/RT_{RT_ALERT_ID}"),
        (f"S2_T1_RT_{RT_ALERT_ID}.tif", f"100/2023/08/RT_{RT_ALERT_ID}/images"),
        (f"S2_T0_RT_{RT_ALERT_ID}.tiff", f"100/2023/08/RT_{RT_ALERT_ID}/images"),
        (f"S2_T0_RT_{RT_ALERT_ID}.jpg", f"100/2023/08/RT_{RT_ALERT_ID}/images"),
        (f"alert_{RT_ALERT_ID}.geojson", f"100/2023/08/{RT_ALERT_ID}"),
        (f"S2_T1_{RT_ALERT_ID}.tif", f"100/2023/08/{RT_ALERT_ID}/images"),
    ],
)
def test_get_rel_filepath_retroactive(filename, expected):
    local_file_path = f"/datalake/100/vector/2023/08/{filename}"
    assert _get_rel_filepath(local_file_path, 100) == expected


def test_alerts_statistics_exclude_retroactive_alerts(tmp_path):
    """Retroactive alerts are prepared for the DB but not counted in statistics,
    even when their month is the same as, or later than, the current alerts'."""
    current = _retroactive_geojson(alert_id="202310900100000001", month="10")
    current_file = tmp_path / "alert_202310900100000001.geojson"
    current_file.write_text(json.dumps(current))

    # Same month as the current alert
    rt_same_month = tmp_path / "RT_202310900100000002.geojson"
    rt_same_month.write_text(
        json.dumps(_retroactive_geojson(alert_id="202310900100000002", month="10"))
    )
    # A later month: would otherwise become the "latest month"
    rt_later_month = tmp_path / "RT_202311900100000003.geojson"
    rt_later_month.write_text(
        json.dumps(_retroactive_geojson(alert_id="202311900100000003", month="11"))
    )

    prepared, stats = prepare_alerts_data(
        local_directory=tmp_path,
        geojson_files=[str(current_file), str(rt_same_month), str(rt_later_month)],
        alerts_provider="test_provider",
    )

    # All alerts are prepared for the DB...
    assert len(prepared) == 3
    # ...but only the current one is counted
    assert stats["total_alerts"] == "1"
    assert stats["date"] == "15/10/2023"


def test_alerts_statistics_exclude_retroactive_alert_ids(tmp_path):
    """An alert whose ID carries the RT_ prefix is retroactive whatever its file is called."""
    geojson = _retroactive_geojson(alert_id=f"RT_{RT_ALERT_ID}")
    test_file = tmp_path / "alerts.geojson"
    test_file.write_text(json.dumps(geojson))

    prepared, stats = prepare_alerts_data(
        local_directory=tmp_path,
        geojson_files=[str(test_file)],
        alerts_provider="test_provider",
    )

    assert len(prepared) == 1
    assert stats is None


def test_alerts_statistics_only_retroactive_alerts(tmp_path):
    test_file = tmp_path / f"RT_{RT_ALERT_ID}.geojson"
    test_file.write_text(json.dumps(_retroactive_geojson()))

    prepared, stats = prepare_alerts_data(
        local_directory=tmp_path,
        geojson_files=[str(test_file)],
        alerts_provider="test_provider",
    )

    assert len(prepared) == 1
    assert stats is None


def test_retroactive_alerts_e2e(pg_database, mock_alerts_storage_client, tmp_path):
    """Retroactive alerts are stored under RT_<id> directories and written to the
    DB, but do not produce a result when they are the only new alerts."""
    asset_storage = tmp_path / "datalake"
    run = dict(
        storage_client=mock_alerts_storage_client,
        alerts_bucket=MOCK_BUCKET_NAME,
        alerts_provider="test_provider",
        territory_id=100,
        db=pg_database,
        db_table_name="fake_alerts_retroactive",
        destination_path=asset_storage,
        max_months_lookback=None,
    )

    # First run: the regular alerts and metadata
    first_result = _main(**run)
    assert first_result is not None

    # The provider then circulates a retroactive alert for an earlier month
    _upload_retroactive_alerts(mock_alerts_storage_client)
    second_result = _main(**run)

    # The retroactive alert is the only new data, so there is nothing to report
    assert second_result is None

    # ...but it is written to the DB
    with psycopg.connect(autocommit=True, **pg_database) as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                "SELECT month_detec, source_file_name FROM fake_alerts_retroactive "
                "WHERE alert_id = %s",
                (RT_ALERT_ID,),
            )
            month_detec, source_file_name = cursor.fetchone()
            assert month_detec == "08"
            assert source_file_name.endswith(
                f"100/2023/08/RT_{RT_ALERT_ID}/RT_{RT_ALERT_ID}.geojson"
            )
            cursor.execute("SELECT COUNT(*) FROM fake_alerts_retroactive")
            assert cursor.fetchone()[0] == 2

    # Files are stored in an RT_<id> directory, keeping their RT_ filenames
    alert_dir = asset_storage / f"100/2023/08/RT_{RT_ALERT_ID}"
    assert (alert_dir / f"RT_{RT_ALERT_ID}.geojson").exists()
    for blob_name in RT_GCS_FILES:
        filename = Path(blob_name).name
        if filename.endswith(".geojson"):
            continue
        assert (alert_dir / "images" / filename).exists()
        assert (alert_dir / "images" / Path(filename).with_suffix(".jpg")).exists()

    # No directory without the RT_ prefix
    assert not (asset_storage / f"100/2023/08/{RT_ALERT_ID}").exists()

    # The regular alert is where it always was
    assert (
        asset_storage
        / "100/2023/09/202309900112345671/alert_202309900112345671.geojson"
    ).exists()


def test_retroactive_alerts_e2e_with_current_alerts(
    pg_database, mock_alerts_storage_client, tmp_path
):
    """When retroactive and current alerts arrive together, the result only
    counts the current ones."""
    _upload_retroactive_alerts(mock_alerts_storage_client)
    # Metadata for territory 100 that the alert data postdates, so the result's
    # statistics come from the alert data
    bucket = mock_alerts_storage_client.bucket(MOCK_BUCKET_NAME)
    bucket.blob("alerts_tier_history.csv").upload_from_string(
        "territory_id,type_alert,month,year,total_alerts,description_alerts,confidence,tier\n"
        "100,001,7,2023,4,illegal_fishing,,2\n"
    )

    result = _main(
        storage_client=mock_alerts_storage_client,
        alerts_bucket=MOCK_BUCKET_NAME,
        alerts_provider="test_provider",
        territory_id=100,
        db=pg_database,
        db_table_name="fake_alerts_retroactive_mixed",
        destination_path=tmp_path / "datalake",
        max_months_lookback=None,
    )

    assert result["alerts_statistics"] == {
        "total_alerts": "1",
        "date": "15/9/2023",
        "description_alerts": "illegal fishing",
    }

    with psycopg.connect(autocommit=True, **pg_database) as conn:
        with conn.cursor() as cursor:
            cursor.execute("SELECT COUNT(*) FROM fake_alerts_retroactive_mixed")
            assert cursor.fetchone()[0] == 2


@pytest.mark.parametrize(
    "max_months_lookback, downloaded", [(1, False), (2, True), (None, True)]
)
@patch("f.common_logic.date_utils.datetime")
def test_retroactive_alerts_max_months_lookback(
    mock_datetime,
    max_months_lookback,
    downloaded,
    pg_database,
    mock_alerts_storage_client,
    tmp_path,
):
    """Retroactive alerts are filtered by the month directory they are in, so a
    lookback of 1 month misses those from earlier months."""
    mock_datetime.now.return_value = datetime(2023, 10, 15)
    _upload_retroactive_alerts(mock_alerts_storage_client)
    asset_storage = tmp_path / "datalake"

    _main(
        storage_client=mock_alerts_storage_client,
        alerts_bucket=MOCK_BUCKET_NAME,
        alerts_provider="test_provider",
        territory_id=100,
        db=pg_database,
        db_table_name="fake_alerts_retroactive_lookback",
        destination_path=asset_storage,
        max_months_lookback=max_months_lookback,
    )

    # The 09/2023 alert is always within the lookback
    assert (
        asset_storage
        / "100/2023/09/202309900112345671/alert_202309900112345671.geojson"
    ).exists()
    assert (
        asset_storage / f"100/2023/08/RT_{RT_ALERT_ID}/RT_{RT_ALERT_ID}.geojson"
    ).exists() is downloaded
