import psycopg
import pytest

from f.common_logic.db_operations import (
    CREATE_NEW_DATASET,
    USE_EXISTING_DATASET,
    StructuredDBWriter,
    check_if_table_exists,
    conninfo,
    create_database_if_not_exists,
    existing_db_table_name,
    ensure_column_mapping_table,
    fetch_column_mappings,
    fetch_table_columns,
    insert_column_mapping,
    fetch_tables_from_postgres,
    resolve_db_table_name,
)
from f.common_logic.identifier_utils import normalize_identifier


def test_fetch_tables_from_postgres(mock_db_connection):
    table_names = ["test_forms", "test_forms_2"]
    writers = [StructuredDBWriter(db_connection_string=mock_db_connection, table_name=name) for name in table_names]

    with writers[0]._get_conn() as conn, conn.cursor() as cursor:
        for writer in writers:
            cursor.execute(
                f"CREATE TABLE {writer.table_name} (_id VARCHAR PRIMARY KEY, field VARCHAR)"
            )

    tables = fetch_tables_from_postgres(db_connection_string=mock_db_connection)

    assert isinstance(tables, list)
    for writer in writers:
        assert writer.table_name in tables


def test_existing_db_table_name_without_db():
    assert existing_db_table_name(db=None) == []
    assert existing_db_table_name() == []
    assert existing_db_table_name(db=None, slug="lake") == []


def test_existing_db_table_name_skips_sidecar_tables(mock_db_dict):
    with psycopg.connect(conninfo(db=mock_db_dict), autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE TABLE kept_dataset (_id text)")
            cur.execute("CREATE TABLE kept_dataset__columns (_id text)")
            cur.execute("CREATE TABLE kept_dataset__labels (_id text)")
            cur.execute("CREATE TABLE kept_dataset__metadata (_id text)")

    values = {option["value"] for option in existing_db_table_name(db=mock_db_dict)}
    assert "kept_dataset" in values
    assert "kept_dataset__columns" not in values
    assert "kept_dataset__labels" not in values
    assert "kept_dataset__metadata" not in values


def test_resolve_db_table_name_requires_an_existing_table(mock_db_dict):
    with pytest.raises(ValueError, match="does not exist"):
        resolve_db_table_name(
            db=mock_db_dict,
            destination_action=USE_EXISTING_DATASET,
            selected_table="missing_dataset",
        )


def test_resolve_db_table_name_requires_a_selection(mock_db_dict):
    with pytest.raises(ValueError, match="Select an existing dataset"):
        resolve_db_table_name(db=mock_db_dict, destination_action=USE_EXISTING_DATASET, selected_table="  ")


def test_resolve_db_table_name_returns_existing_table(mock_db_dict):
    with psycopg.connect(conninfo(db=mock_db_dict), autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE TABLE kept_dataset (_id text PRIMARY KEY)")

    assert (
        resolve_db_table_name(
            db=mock_db_dict,
            destination_action=USE_EXISTING_DATASET,
            selected_table="kept_dataset",
        )
        == "kept_dataset"
    )


def test_resolve_db_table_name_requires_a_new_name(mock_db_dict):
    with pytest.raises(ValueError, match="db_table_name"):
        resolve_db_table_name(db=mock_db_dict, destination_action=CREATE_NEW_DATASET, db_table_name="  ")
    with pytest.raises(ValueError, match="db_table_name"):
        resolve_db_table_name(db=mock_db_dict, destination_action=CREATE_NEW_DATASET, db_table_name="x" * 55)


def test_resolve_db_table_name_returns_new_name(mock_db_dict):
    assert (
        resolve_db_table_name(db=mock_db_dict, destination_action=CREATE_NEW_DATASET, db_table_name=" fresh ")
        == "fresh"
    )


def test_resolve_db_table_name_accepts_an_existing_name(mock_db_dict):
    with psycopg.connect(conninfo(db=mock_db_dict), autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE TABLE observations (_id text)")

    assert (
        resolve_db_table_name(
            db=mock_db_dict,
            destination_action=CREATE_NEW_DATASET,
            db_table_name="observations",
        )
        == "observations"
    )


def test_resolve_db_table_name_lowercases_an_existing_name(mock_db_dict):
    with psycopg.connect(conninfo(db=mock_db_dict), autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE TABLE observations (_id text)")

    assert (
        resolve_db_table_name(
            db=mock_db_dict,
            destination_action=CREATE_NEW_DATASET,
            db_table_name="Observations",
        )
        == "observations"
    )


def test_resolve_db_table_name_rejects_unknown_action(mock_db_dict):
    with pytest.raises(ValueError, match="destination_action"):
        resolve_db_table_name(db=mock_db_dict, destination_action="nope", db_table_name="fresh")


def test_check_if_table_exists(mock_db_connection):
    writer = StructuredDBWriter(db_connection_string=mock_db_connection, table_name="existing_table")

    submissions = [
        {"_id": "1", "field": "value"},
    ]
    writer.handle_output(submissions)

    assert check_if_table_exists(db_connection_string=mock_db_connection, table_name="existing_table")
    assert not check_if_table_exists(db_connection_string=mock_db_connection, table_name="nonexistent_table")


def test_create_database_if_not_exists(mock_db_dict):
    """Test creating a new database."""

    test_db_name = "test_new_database"

    # Clean up if it exists from previous test
    postgres_conn = {**mock_db_dict, "dbname": "postgres"}
    with psycopg.connect(conninfo(db=postgres_conn), autocommit=True) as conn:
        with conn.cursor() as cursor:
            cursor.execute(f"DROP DATABASE IF EXISTS {test_db_name}")

    # Test creating the database
    created = create_database_if_not_exists(db=mock_db_dict, dbname=test_db_name)
    assert created is True

    # Verify database exists
    with psycopg.connect(conninfo(db=postgres_conn), autocommit=True) as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                SELECT EXISTS (
                    SELECT 1 FROM pg_database WHERE datname = %s
                )
                """,
                (test_db_name,),
            )
            assert cursor.fetchone()[0] is True

    # Test that calling it again returns False (already exists)
    created_again = create_database_if_not_exists(db=mock_db_dict, dbname=test_db_name)
    assert created_again is False

    # Clean up
    with psycopg.connect(conninfo(db=postgres_conn), autocommit=True) as conn:
        with conn.cursor() as cursor:
            cursor.execute(f"DROP DATABASE {test_db_name}")


def test_mapping_table_creation(mock_db_connection):
    writer = StructuredDBWriter(
        db_connection_string=mock_db_connection,
        table_name="test_forms",
        use_mapping_table=True,
    )

    submissions = [
        {"_id": "1", "complex.field": "value1"},
        {"_id": "2", "complex.field": "value2"},
    ]
    writer.handle_output(submissions)

    # Check the mapping table contains expected mappings
    mapping_table = f"{writer.table_name}__columns"
    with writer._get_conn() as pgconn:
        mappings = writer._get_existing_mappings(pgconn, mapping_table)
    assert "complex.field" in mappings
    assert mappings["complex.field"] == "complexfield"


def test_no_mapping_table_creation(mock_db_connection):
    writer = StructuredDBWriter(db_connection_string=mock_db_connection, table_name="test_forms")

    submissions = [
        {"_id": "1", "complex.field": "value1"},
        {"_id": "2", "complex.field": "value2"},
    ]
    writer.handle_output(submissions)

    # Check the mapping table does not exist
    with writer._get_conn() as pgconn:
        with pgconn.cursor() as cursor:
            cursor.execute(
                "SELECT * FROM information_schema.tables WHERE table_name = %s",
                (f"{writer.table_name}__columns",),
            )
            assert cursor.fetchone() is None

        # Check that the fields were sanitized
        columns = writer._inspect_schema(pgconn, writer.table_name)
        assert "complexfield" in columns


def test_reverse_properties_handling(mock_db_connection):
    writer = StructuredDBWriter(
        db_connection_string=mock_db_connection,
        table_name="nested_data",
        reverse_properties_separated_by="/",
        str_replace=[("/", "__")],
    )

    submissions = [
        {"_id": "1", "group1/subgroup/field": "value", "group2/field": "value2"}
    ]
    writer.handle_output(submissions)

    # Check the table columns reflect reversed and transformed paths
    with writer._get_conn() as pgconn:
        columns = writer._inspect_schema(pgconn, "nested_data")
        assert "field__subgroup__group1" in columns
        assert "field__group2" in columns


def test_long_table_name_truncation(mock_db_connection):
    very_long_name = "this_is_an_extremely_long_table_name_that_exceeds_postgresql_limits_significantly_2023"
    writer = StructuredDBWriter(
        db_connection_string=mock_db_connection,
        table_name=very_long_name,
        use_mapping_table=True,
    )

    # Verify both main and mapping table names are properly truncated
    assert len(writer.table_name) == 63
    assert (
        writer.table_name
        == "this_is_an_extremely_long_table_name_that_exceeds_postgresql_li"
    )
    mapping_table = "this_is_an_extremely_long_table_name_that_exceeds_post__columns"
    assert len(mapping_table) == 63

    # Verify tables can be created with truncated names
    submissions = [{"_id": "1", "test": "value"}]
    writer.handle_output(submissions)

    # Verify both tables exist and are accessible
    with writer._get_conn() as pgconn:
        assert len(writer._inspect_schema(pgconn, writer.table_name)) > 1
        assert len(writer._inspect_schema(pgconn, mapping_table)) > 1


def test_truncated_table_name_retains_suffix(mock_db_connection):
    very_long_name = (
        "this_is_an_extremely_long_table_name_that_should_truncate_properly"
    )
    suffix = "labels"
    writer = StructuredDBWriter(
        db_connection_string=mock_db_connection,
        table_name=very_long_name,
        suffix=suffix,
        use_mapping_table=False,
    )

    # Table name should end with __labels and be max 63 chars
    assert writer.table_name.endswith(f"__{suffix}")
    assert len(writer.table_name) <= 63

    # Actual table should be creatable and inspectable
    submissions = [{"_id": "1", "field": "value"}]
    writer.handle_output(submissions)
    with writer._get_conn() as pgconn:
        assert writer._inspect_schema(pgconn, writer.table_name)


def test_table_name_normalization_to_lowercase(mock_db_connection):
    writer = StructuredDBWriter(
        db_connection_string=mock_db_connection,
        table_name="ALL_CAPS_TABLE_NAME",
        use_mapping_table=True,
    )

    submissions = [{"_id": "1", "key": "value"}]
    writer.handle_output(submissions)

    assert writer.table_name == "all_caps_table_name"

    mapping_table = f"{writer.table_name}__columns"
    assert mapping_table == "all_caps_table_name__columns"

    with writer._get_conn() as conn, conn.cursor() as cursor:
        cursor.execute(
            "SELECT 1 FROM information_schema.tables WHERE table_name = %s",
            (writer.table_name,),
        )
        assert cursor.fetchone() is not None

        cursor.execute(
            "SELECT 1 FROM information_schema.tables WHERE table_name = %s",
            (mapping_table,),
        )
        assert cursor.fetchone() is not None


def test_handle_output_reports_inserted_ids(mock_db_dict):
    writer = StructuredDBWriter(
        db_connection_string=conninfo(db=mock_db_dict), table_name="test_dataset"
    )
    writer.handle_output([{"_id": "1", "name": "Alice"}, {"_id": "2", "name": "Bob"}])
    assert writer.inserted_ids == ["1", "2"]

    # Updated and unchanged rows are not reported; the list covers only the latest call.
    writer.handle_output(
        [
            {"_id": "1", "name": "Alicia"},
            {"_id": "2", "name": "Bob"},
            {"_id": "3", "name": "Charlie"},
        ]
    )
    assert writer.inserted_ids == ["3"]


def test_non_latin_table_and_column_names(mock_db_connection):
    """Thai (and other non-Latin) dataset/column names must round-trip via StructuredDBWriter."""
    table_name = normalize_identifier(name="สำรวจใหม่")
    assert table_name == "สำรวจใหม่"

    writer = StructuredDBWriter(db_connection_string=mock_db_connection, table_name=table_name)
    submissions = [
        {"_id": "1", "อีเห็น": "sighting-a", "notes": "ok"},
        {"_id": "2", "อีเห็น": "sighting-b", "notes": "ok"},
    ]
    writer.handle_output(submissions)

    assert writer.table_name == "สำรวจใหม่"

    with writer._get_conn() as pgconn:
        columns = writer._inspect_schema(pgconn, writer.table_name)
        assert "อีเห็น" in columns
        assert "notes" in columns
        assert "_" not in columns  # must not collapse Thai columns to "_"

        with pgconn.cursor() as cursor:
            cursor.execute(
                'SELECT "_id", "อีเห็น", "notes" FROM "สำรวจใหม่" ORDER BY "_id"'
            )
            rows = cursor.fetchall()

    assert rows == [
        ("1", "sighting-a", "ok"),
        ("2", "sighting-b", "ok"),
    ]


def test_mapping_helpers_respect_schema_and_transaction(mock_db_connection):
    with psycopg.connect(mock_db_connection) as conn, conn.cursor() as cursor:
        cursor.execute("CREATE SCHEMA alternate")
        cursor.execute("CREATE TABLE public.fields (unrelated INTEGER)")
        ensure_column_mapping_table(cursor, "fields", schema="alternate")
        conn.commit()

        assert fetch_table_columns(cursor, "fields", schema="alternate") == {
            "original_column": "text",
            "sql_column": "text",
        }
        for stored in ("name", "other_name"):
            insert_column_mapping(
                cursor, "fields", "Observer's name", stored, schema="alternate"
            )
        assert sorted(fetch_column_mappings(cursor, "fields", schema="alternate")) == [
            ("Observer's name", "name"),
            ("Observer's name", "other_name"),
        ]
        conn.rollback()
        assert fetch_column_mappings(cursor, "fields", schema="alternate") == []
