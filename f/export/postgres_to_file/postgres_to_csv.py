import logging

from psycopg import connect, sql

from f.common_logic.db_operations import (
    USE_EXISTING_DATASET,
    DynSelect_db_table_name,
    conninfo,
    existing_db_table_name as list_dataset_tables,
    fetch_table_columns,
    postgresql,
    resolve_db_table_name,
)
from f.common_logic.file_operations import get_safe_file_path
from f.common_logic.ingest import _dataset_is_eligible, _validate_editable_dataset

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def db_table_name(db: postgresql | None = None):
    """Windmill dynamic select. Only `db` is an argument, so the picker does not wait on the other fields."""
    return list_dataset_tables(db)


def _editable_query(cursor, table_name):
    """Keep the stored names and expose the warehouse key only as _gc_id."""
    if not _dataset_is_eligible(cursor, table_name):
        raise ValueError("Choose a compatible Guardian Connector dataset for editing.")
    columns = fetch_table_columns(cursor, table_name, schema="public")
    _validate_editable_dataset(table_name, columns)
    fields = sql.SQL(", ").join(
        sql.SQL("_id AS _gc_id") if column == "_id" else sql.Identifier(column)
        for column in columns
    )
    return sql.SQL("(SELECT {} FROM {})").format(
        fields, sql.Identifier("public", table_name)
    )


def main(
    db: postgresql,
    db_table_name: DynSelect_db_table_name,
    storage_path: str = "/persistent-storage/datalake/export",
    editable: bool = False,
):
    """
    Export a PostgreSQL table to a CSV file using the COPY command.

    This function uses psycopg's `copy` method to execute a SQL COPY command
    that exports the specified table to a CSV file. For more details on `copy`,
    see the documentation: https://www.psycopg.org/psycopg3/docs/basic/copy.html

    Parameters
    ----------
    db : postgresql
        The PostgreSQL database connection object.
    db_table_name : str
        The public table to export.
    storage_path : str, optional
        The directory path where the CSV file will be saved. Defaults to
        "/persistent-storage/datalake/export".
    editable : bool, optional
        Write a separate .editable.csv file for Dataset Importer V2 updates.
    """
    db_table_name = resolve_db_table_name(
        db, USE_EXISTING_DATASET, selected_table=db_table_name
    )
    out_path = get_safe_file_path(
        storage_path, db_table_name, "editable.csv" if editable else "csv"
    )
    out_path.parent.mkdir(parents=True, exist_ok=True)

    conn_str = conninfo(db)

    try:
        with connect(conn_str, autocommit=True) as conn, conn.cursor() as cur:
            source = (
                _editable_query(cur, db_table_name)
                if editable
                else sql.Identifier(db_table_name)
            )
            copy_sql = sql.SQL(
                "COPY {} TO STDOUT WITH (FORMAT CSV, HEADER, ENCODING 'UTF8')"
            ).format(source)
            with cur.copy(copy_sql) as copy, out_path.open("wb") as output:
                for data in copy:
                    output.write(data)
            logger.info(f"Exported {db_table_name} to {out_path}")
    except Exception as e:
        logger.error(f"Failed to export {db_table_name} to CSV: {e}")
        raise
