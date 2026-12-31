import textwrap

import psycopg
import pytest

from f.export.postgres_to_file.postgres_to_csv import main


def test_script_e2e(pg_database, database_mock_data, tmp_path):
    asset_storage = tmp_path / "datalake/export"

    main(
        db=pg_database,
        db_table_name="comapeo_data",
        storage_path=asset_storage,
    )

    with open(asset_storage / "comapeo_data.csv") as f:
        data = f.read()
        expected_data = textwrap.dedent("""\
            _gc_id,lat,deleted,created_at,updated_at,project_name,type,g__type,g__coordinates,attachments,notes,project_id,animal_type,lon
            doc_id_1,-33.8688,False,2024-10-14T20:18:14.206Z,2024-10-14T20:18:14.206Z,Forest Expedition,water,Point,"[151.2093, -33.8688]",capybara.jpg,Rapid,forest_expedition,,151.2093
            doc_id_2,48.8566,False,2024-10-15T21:19:15.207Z,2024-10-15T21:19:15.207Z,River Mapping,animal,Point,"[2.3522, 48.8566]",capybara.jpg,Capybara,river_mapping,capybara,2.3522
            doc_id_3,35.6895,False,2024-10-16T22:20:16.208Z,2024-10-16T22:20:16.208Z,Historical Site,location,Point,"[139.6917, 35.6895]",,Former village site,historical,,139.6917
        """)
        assert data == expected_data


def test_export_keeps_stored_names_and_preserves_csv_values(pg_database, tmp_path):
    with psycopg.connect(**pg_database) as conn:
        conn.execute(
            'CREATE TABLE birds (_id TEXT PRIMARY KEY, "Bird_Name" TEXT, '
            'source_id TEXT, "select" TEXT, note TEXT)'
        )
        conn.execute(
            "INSERT INTO birds VALUES (%s, %s, %s, %s, %s)",
            ("G", 'Ibis, "rouge"\nBrésil', "0123", None, ""),
        )

    main(pg_database, "birds", tmp_path)
    assert (tmp_path / "birds.csv").read_bytes() == (
        '_gc_id,Bird_Name,source_id,select,note\n'
        'G,"Ibis, ""rouge""\nBrésil",0123,,""\n'
    ).encode()


def test_conflicting_gc_id_rejected_before_overwriting_file(pg_database, tmp_path):
    with psycopg.connect(**pg_database) as conn:
        conn.execute("CREATE TABLE birds (_id TEXT PRIMARY KEY, _gc_id TEXT)")
    path = tmp_path / "birds.csv"
    path.write_text("previous")
    with pytest.raises(ValueError, match="_gc_id"):
        main(pg_database, "birds", tmp_path)
    assert path.read_text() == "previous"
