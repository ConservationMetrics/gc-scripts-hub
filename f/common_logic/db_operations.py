"""
This module provides functions and classes for interacting with PostgreSQL databases.
"""

# requirements:
# psycopg[binary]

import json
import logging

from psycopg import Error, connect, errors, sql

from f.common_logic.identifier_utils import (
    normalize_identifier,
    sanitize_sql_message,
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


postgresql = dict


def _normalize_value_for_comparison(value):
    """
    Normalize a value for comparison between new data and existing database rows.

    Treats empty strings as None (NULL) to match how StructuredDBWriter stores values.
    Converts all non-None, non-empty values to strings for consistent comparison.

    Parameters
    ----------
    value : any
        The value to normalize.

    Returns
    -------
    str or None
        The normalized value as a string, or None if the value is None or empty string.
    """
    if value is None or value == "":
        return None
    return str(value)


def conninfo(db: postgresql):
    """Convert a `postgresql` Windmill Resources to psycopg3-style connection string"""
    # password is optional
    password_part = f" password={db['password']}" if "password" in db else ""
    conn = "dbname={dbname} user={user} host={host} port={port}".format(**db)
    return conn + password_part


def column_mapping_table_name(table_name):
    """Return the established mapping-table name for a dataset."""
    return f"{table_name[:54]}__columns"


def ensure_column_mapping_table(cursor, table_name, schema=None, upgrade_types=False):
    """Create a warehouse-compatible column mapping table if it is absent.

    The caller owns the connection and transaction so this helper is safe for
    both the legacy autocommit writer and transactional import strategies.
    """
    identifier = (
        sql.Identifier(schema, table_name) if schema else sql.Identifier(table_name)
    )
    cursor.execute(
        sql.SQL(
            """CREATE TABLE IF NOT EXISTS {} (
            original_column TEXT NULL,
            sql_column TEXT NOT NULL);"""
        ).format(identifier)
    )
    if upgrade_types:
        cursor.execute(
            sql.SQL(
                """ALTER TABLE {}
                ALTER COLUMN original_column TYPE TEXT,
                ALTER COLUMN sql_column TYPE TEXT"""
            ).format(identifier)
        )


def check_if_table_exists(
    db_connection_string: str, table_name: str, schema: str = "public"
):
    """Check if a table exists in the database, returns a boolean. Default schema is public."""
    with connect(db_connection_string, autocommit=True) as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM information_schema.tables
                    WHERE table_schema = %s AND table_name = %s
                )
                """,
                (schema, table_name),
            )
            return cursor.fetchone()[0]


def create_database_if_not_exists(db: postgresql, dbname: str):
    """
    Create a PostgreSQL database if it doesn't already exist.

    Connects to the 'postgres' database to check and create the target database.

    Parameters
    ----------
    db : postgresql
        Database connection parameters (must include host, port, user, password).
    dbname : str
        Name of the database to create if it doesn't exist.

    Returns
    -------
    bool
        True if database was created, False if it already existed.
    """
    # Connect to 'postgres' database to check/create the target database
    postgres_conn = {**db, "dbname": "postgres"}
    conn_str = conninfo(postgres_conn)

    with connect(conn_str, autocommit=True) as conn:
        with conn.cursor() as cursor:
            # Check if database exists
            cursor.execute(
                """
                SELECT EXISTS (
                    SELECT 1 
                    FROM pg_database 
                    WHERE datname = %s
                )
                """,
                (dbname,),
            )
            exists = cursor.fetchone()[0]

            if not exists:
                # Create database - must use sql.Identifier for database name
                logger.info(f"Creating database: {dbname}")
                cursor.execute(
                    sql.SQL("CREATE DATABASE {dbname}").format(
                        dbname=sql.Identifier(dbname)
                    )
                )
                logger.info(f"Successfully created database: {dbname}")
                return True
            else:
                logger.debug(f"Database already exists: {dbname}")
                return False


def fetch_tables_from_postgres(
    db_connection_string: str, *, connect_timeout: int | None = None
):
    """Fetch all table names from the public schema of the PostgreSQL database. Returns a list of table names."""
    connect_kwargs = {"autocommit": True}
    if connect_timeout is not None:
        connect_kwargs["connect_timeout"] = connect_timeout
    try:
        with connect(db_connection_string, **connect_kwargs) as conn:
            with conn.cursor() as cursor:
                cursor.execute("""
                    SELECT table_name FROM information_schema.tables
                    WHERE table_schema = 'public'
                """)
                return [row[0] for row in cursor.fetchall()]
    except Exception as e:
        logger.error(f"Error fetching tables: {e}")
        return []


USE_EXISTING_DATASET = "use_existing_dataset"
CREATE_NEW_DATASET = "create_new_dataset"
# Companion tables written beside a dataset; not valid pull targets.
_SIDECAR_TABLE_SUFFIXES = ("__columns", "__labels", "__metadata")
_DB_CONN_KEYS = frozenset({"dbname", "user", "host", "port"})

# Windmill dynamic select: the alias suffix is the function Windmill calls,
# and that function name must match the script argument.
DynSelect_existing_db_table_name = str
# Readers and exports keep the argument name `db_table_name` so a saved
# schedule payload still matches.
DynSelect_db_table_name = str


def _nonempty(value: str | None) -> str | None:
    if not isinstance(value, str):
        return None
    text = value.strip()
    return text or None


def existing_db_table_name(db: postgresql | None = None, **_):
    """Public dataset tables on ``db``, for a Windmill dynamic select."""
    if not isinstance(db, dict) or not _DB_CONN_KEYS <= db.keys():
        return []
    return [
        {"value": name, "label": name}
        for name in sorted(
            fetch_tables_from_postgres(conninfo(db), connect_timeout=10)
        )
        if not name.endswith(_SIDECAR_TABLE_SUFFIXES)
    ]


def resolve_db_table_name(
    db: postgresql,
    destination_action: str,
    db_table_name: str | None = None,
    selected_table: str | None = None,
) -> str:
    """Return the table to write, from an existing dataset or a typed name.

    ``destination_action`` is ``USE_EXISTING_DATASET`` or ``CREATE_NEW_DATASET``.
    An existing dataset must already be a public table. A typed name must be
    non-empty and at most 54 characters. It is lowercased, matching
    ``StructuredDBWriter``. Creates the dataset if needed; updates it if it
    already exists.
    """
    if destination_action == USE_EXISTING_DATASET:
        name = _nonempty(selected_table)
        if name is None:
            raise ValueError("Select an existing dataset.")
        if not check_if_table_exists(conninfo(db), name):
            raise ValueError(f"Dataset '{name}' does not exist.")
        return name
    if destination_action != CREATE_NEW_DATASET:
        raise ValueError(
            "destination_action must be "
            f"{USE_EXISTING_DATASET!r} or {CREATE_NEW_DATASET!r}."
        )
    name = _nonempty(db_table_name)
    if name is None or len(name) > 54:
        raise ValueError(
            "db_table_name must be a non-empty table name of at most 54 characters."
        )
    return name.lower()


def fetch_data_from_postgres(db_connection_string: str, table_name: str):
    """
    Fetches all data from a specified PostgreSQL table.

    Parameters
    ----------
        db_connection_string (str): The connection string for the PostgreSQL database.
        table_name (str): The name of the table to fetch data from.

    Returns
    -------
        tuple: A tuple containing a list of column names and a list of rows fetched from the table.
    """

    try:
        with connect(db_connection_string, autocommit=True) as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    sql.SQL("SELECT * FROM {table_name}").format(
                        table_name=sql.Identifier(table_name)
                    )
                )
                columns = [desc[0] for desc in cursor.description]
                rows = cursor.fetchall()
    except Error as e:
        logger.error(f"Error fetching data from {table_name}: {e}")
        raise

    logger.info(f"Data fetched from {table_name}")
    return columns, rows


def truncate_table(
    db_connection_string: str,
    table_name: str,
    schema: str = "public",
    *,
    restart_identity: bool = False,
    cascade: bool = False,
):
    """
    Truncate a table if it exists.

    Parameters
    ----------
    db_connection_string : str
        psycopg connection string.
    table_name : str
        Table name (without schema).
    schema : str, optional
        Schema name (default: "public").
    restart_identity : bool, optional
        If True, also resets any identity sequences (default: False).
    cascade : bool, optional
        If True, also truncates tables with foreign-key dependencies (default: False).
    """
    with connect(db_connection_string, autocommit=True) as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM information_schema.tables
                    WHERE table_schema = %s AND table_name = %s
                )
                """,
                (schema, table_name),
            )
            exists = cursor.fetchone()[0]

            if not exists:
                return False

            query = sql.SQL("TRUNCATE TABLE {table}").format(
                table=sql.Identifier(schema, table_name)
            )
            if restart_identity:
                query += sql.SQL(" RESTART IDENTITY")
            if cascade:
                query += sql.SQL(" CASCADE")

            cursor.execute(query)
            return True


def summarize_new_rows_updates_and_columns(
    db: postgresql,
    table_name: str,
    new_data: list[dict],
    primary_key: str = "_id",
    str_replace: list[tuple[str, str]] = None,
    reverse_properties_separated_by: str = None,
    sep_policy: str = "remove",
):
    """
    Compare uploaded dataset against existing table to determine impact.

    IMPORTANT: This function must stay in sync with StructuredDBWriter behavior.
    When calling this function, pass the same str_replace and reverse_properties_separated_by
    parameters that you intend to use when creating the StructuredDBWriter instance.

    Value comparison uses _normalize_value_for_comparison() to match how StructuredDBWriter
    stores values (empty strings treated as NULL).

    Parameters
    ----------
    db : postgresql
        Database connection dictionary.
    table_name : str
        Name of the existing table to compare against.
    new_data : list[dict]
        List of dictionaries representing the new data rows to be imported.
    primary_key : str, optional
        Column name to use as primary key for identifying updates (default: "_id").
    str_replace : list of tuple, optional
        List of (old, new) strings to apply during column name sanitization.
        Must match the StructuredDBWriter settings. Defaults to [("/", "__"), ("$", "__")].
    reverse_properties_separated_by : str or None, optional
        If provided, splits keys on this character, reverses segments, and rejoins.
        Must match the StructuredDBWriter settings. Defaults to None.
    sep_policy : str, optional
        Column-name separator policy for ``sanitize_sql_message``. Must match
        StructuredDBWriter. Defaults to ``"remove"``.

    Returns
    -------
    tuple[int, int, int]
        A tuple containing:
        - new_rows : Number of rows that would be inserted (new primary keys)
        - updates : Number of existing rows that would be updated (changed values)
        - new_columns : Number of new columns that would be added to the table
    """
    # Apply same defaults as StructuredDBWriter to ensure consistency
    if str_replace is None:
        str_replace = [("/", "__"), ("$", "__")]
    if not new_data:
        return 0, 0, 0

    with connect(conninfo(db), autocommit=True) as conn:
        with conn.cursor() as cursor:
            # Get existing columns in the table
            cursor.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_name = %s AND table_schema = 'public'
                """,
                (table_name,),
            )
            existing_columns = {row[0] for row in cursor.fetchall()}
            logger.info(f"Existing table has {len(existing_columns)} columns")

            # Get all column names from new data
            # IMPORTANT: Preserve the order of columns as they appear in the first row
            # because sanitize_sql_message assigns collision suffixes based on iteration order
            new_data_columns_raw = []
            seen = set()
            for row in new_data:
                for col in row.keys():
                    if col not in seen:
                        new_data_columns_raw.append(col)
                        seen.add(col)
            logger.info(f"New data has {len(new_data_columns_raw)} columns (raw)")

            # Normalize new data column names using sanitize_sql_message to match
            # how StructuredDBWriter actually creates columns (with collision handling)
            # Create a dummy row with all columns to get the normalized column names
            # Use the first actual row to preserve the original key order
            dummy_row = new_data[0].copy() if new_data else {}
            # Add any missing columns from other rows (preserve order)
            for col in new_data_columns_raw:
                if col not in dummy_row:
                    dummy_row[col] = None

            sanitized, column_mapping = sanitize_sql_message(
                dummy_row,
                column_renames={},  # Start with empty mappings
                reverse_properties_separated_by=reverse_properties_separated_by,
                str_replace=str_replace,
                maxlen=63,
                sep_policy=sep_policy,
            )

            # Extract just the normalized column names (values from column_mapping)
            new_data_columns_normalized = set(column_mapping.values())

            logger.info(
                f"New data has {len(new_data_columns_normalized)} columns (normalized)"
            )

            # Calculate new columns using normalized names
            new_columns_set = new_data_columns_normalized - existing_columns
            new_columns = len(new_columns_set)

            if new_columns > 0:
                logger.info(f"Detected {new_columns} new columns")
            else:
                logger.info("No new columns detected")

            # Get existing primary keys and their data
            # Normalize primary key name to match database
            normalized_primary_key = normalize_identifier(primary_key)

            if normalized_primary_key in existing_columns:
                # Fetch only the columns that exist in both datasets for comparison
                common_columns = existing_columns & new_data_columns_normalized
                if not common_columns:
                    # No common columns - all rows are new
                    return len(new_data), 0, new_columns

                # Build query to fetch existing data
                column_list = sql.SQL(", ").join(map(sql.Identifier, common_columns))
                query = sql.SQL("SELECT {columns} FROM {table}").format(
                    columns=column_list, table=sql.Identifier(table_name)
                )
                cursor.execute(query)

                # Use the column_mapping we created earlier (from sanitize_sql_message)
                # This already has the correct raw -> normalized mappings with collision handling
                raw_to_normalized = column_mapping

                # Create reverse mapping (normalized to raw) for looking up values in new_data
                normalized_to_raw = {v: k for k, v in raw_to_normalized.items()}

                # Create lookup of existing rows by primary key
                existing_rows = {}
                for row in cursor.fetchall():
                    row_dict = dict(zip(common_columns, row))
                    if normalized_primary_key in row_dict:
                        # Normalize values for comparison using shared logic
                        normalized = {
                            k: _normalize_value_for_comparison(v)
                            for k, v in row_dict.items()
                        }
                        existing_rows[str(row_dict[normalized_primary_key])] = (
                            normalized
                        )

                # Compare new data against existing
                new_rows_count = 0
                updates_count = 0

                for new_row in new_data:
                    # Get primary key value using raw column name
                    pk_value = str(new_row.get(primary_key))

                    if pk_value not in existing_rows:
                        # This is a new row
                        new_rows_count += 1
                    else:
                        # Check if any values differ in common columns
                        existing_row = existing_rows[pk_value]
                        has_changes = False

                        for normalized_col in common_columns:
                            # Map normalized column back to raw column name to get value from new_data
                            raw_col = normalized_to_raw.get(
                                normalized_col, normalized_col
                            )
                            new_val = new_row.get(raw_col)
                            existing_val = existing_row.get(normalized_col)

                            # Normalize for comparison using shared logic
                            new_val_norm = _normalize_value_for_comparison(new_val)
                            existing_val_norm = _normalize_value_for_comparison(
                                existing_val
                            )

                            if new_val_norm != existing_val_norm:
                                has_changes = True
                                break

                        if has_changes:
                            updates_count += 1

                return new_rows_count, updates_count, new_columns

            else:
                # Primary key doesn't exist in table - all rows are new
                return len(new_data), 0, new_columns


class StructuredDBWriter:
    """
     StructuredDBWriter writes structured or semi-structured data (e.g., form submissions, GeoJSON features)
     into a PostgreSQL table. It optionally supports dynamic schema evolution and column mapping, or can rely on a predefined schema setup.

     Parameters
     ----------
     db_connection_string : str
         PostgreSQL connection string.
     table_name : str
         Destination table name for the data.
     suffix : bool
        If provided, appends `__<suffix>` to the table name. The full name will be truncated
        to 63 characters to satisfy PostgreSQL’s identifier length limit. This is useful for
        creating auxiliary tables (e.g., labels, columns) associated with a primary data table.
    use_mapping_table : bool
       If True, maintains a mapping table that maps original keys to SQL-safe column names.
    reverse_properties_separated_by : str or None
       If provided, splits keys on this character, reverses segments, and rejoins — useful for nested property flattening.
     str_replace : list of tuple, optional
         List of (old, new) strings to apply to keys during sanitization.
     sep_policy : str, optional
         Separator policy for column sanitization (``"remove"`` or ``"underscore"``).
         Defaults to ``"remove"`` to match existing warehouse columns.
     predefined_schema : callable or None, optional
         If provided, this function is executed to create or validate the schema before inserting any data.
         Signature: `(cursor, table_name) -> None`

     Typical Use Cases
     -----------------
     - Writing cleaned KoboToolbox or ODK form data to a SQL table.
     - Ingesting GeoJSON features with flattened geometry and properties.
     - Storing alert data with a strict, predefined schema.
    """

    def __init__(
        self,
        db_connection_string,
        table_name,
        suffix=None,
        use_mapping_table=False,
        reverse_properties_separated_by=None,
        str_replace=[("/", "__"), ("$", "__")],
        sep_policy="remove",
        predefined_schema=None,
    ):
        self.db_connection_string = db_connection_string

        # Table name is converted to lowercase to ensure consistency
        table_name = table_name.lower()
        self.base_table_name = table_name

        # Safely truncate the table to 63 characters
        # If suffix is provided (e.g., "labels"), create a derived table name.
        # TODO: ...while retaining uniqueness
        self.suffix = suffix

        if suffix:
            max_base_length = 63 - len(f"__{suffix}")
            base = table_name[:max_base_length]
            self.table_name = f"{base}__{suffix}"
        else:
            self.table_name = table_name[:63]
        self.use_mapping_table = use_mapping_table
        self.reverse_separator = reverse_properties_separated_by
        self.str_replace = str_replace
        self.sep_policy = sep_policy
        self.predefined_schema = predefined_schema

    def _get_conn(self):
        """
        Establishes a connection to the PostgreSQL database using the class's configured connection string.
        """
        return connect(self.db_connection_string, autocommit=True)

    def delete_by_ids(self, record_ids: list[str]) -> int:
        """Delete the specified IDs from this dataset if the table exists.

        Returns the number of rows actually removed, i.e. IDs that were
        previously written to the table. IDs not present are not counted.
        """
        deleted_count = 0
        if record_ids:
            table = sql.Identifier(self.table_name)
            with self._get_conn() as pgconn, pgconn.cursor() as cursor:
                cursor.execute("SELECT to_regclass(%s)", (table.as_string(pgconn),))
                if cursor.fetchone()[0] is not None:
                    cursor.execute(
                        sql.SQL("DELETE FROM {} WHERE _id = ANY(%s)").format(table),
                        (record_ids,),
                    )
                    deleted_count = cursor.rowcount
        logger.info(f"Total rows deleted: {deleted_count}")
        return deleted_count

    def _inspect_schema(self, pgconn, table_name):
        """Fetches the column names of the given table."""
        with pgconn.cursor() as cursor:
            cursor.execute(
                "SELECT column_name FROM information_schema.columns WHERE table_name = %s",
                (table_name,),
            )
            return [row[0] for row in cursor.fetchall()]

    def _get_existing_mappings(self, pgconn, table_name):
        """Fetches the current column names of the given form table."""
        with pgconn.cursor() as cursor:
            cursor.execute(f"SELECT original_column, sql_column FROM {table_name};")
            return {row[0]: row[1] for row in cursor.fetchall()}

    def _create_missing_mappings(self, pgconn, table_name, missing_columns):
        """Generates and executes SQL statements to add missing mappings to the table.

        Each column mapping is created in its own transaction;
        if this fails for some column (e.g. already exists or other error), that will not affect the other columns' mappings.
        """
        with pgconn.cursor() as cursor:
            for original_column, sql_column in missing_columns.items():
                try:
                    query = f"""
                    INSERT INTO {table_name} (original_column, sql_column)
                    VALUES ('{original_column}', '{sql_column}');
                    """
                    cursor.execute(query)
                except errors.UniqueViolation:
                    logger.info(
                        f"Skipping insert of mappings into {table_name} due to UniqueViolation, this mapping column has been accounted for already in the past: {sql_column}"
                    )
                    continue
                except Exception as e:
                    logger.error(
                        f"An error occurred while creating missing columns {original_column},{sql_column} for {table_name}: {e}"
                    )
                    raise

    def _get_existing_cols(self, pgconn, table_name, columns_table_name):
        """Fetches the column names of the given table."""
        with pgconn.cursor() as cursor:
            ensure_column_mapping_table(cursor, columns_table_name)
            cursor.execute(
                "SELECT column_name FROM information_schema.columns WHERE table_name = %s",
                (table_name,),
            )
            return [row[0] for row in cursor.fetchall()]

    def _create_missing_fields(self, pgconn, table_name, missing_columns):
        """Generates and executes SQL statements to add missing fields to the table.

        Each column is created in its own transaction;
        if this fails for some column (e.g. already exists or other error), that will not affect the other columns being created.
        """
        table_name = sql.Identifier(table_name)

        with pgconn.cursor() as cursor:
            query = sql.SQL(
                "CREATE TABLE IF NOT EXISTS {table_name} (_id TEXT PRIMARY KEY);"
            ).format(table_name=table_name)
            cursor.execute(query)

            for sanitized_column in missing_columns:
                if sanitized_column == "_id":
                    continue
                try:
                    query = sql.SQL(
                        "ALTER TABLE {table_name} ADD COLUMN {colname} TEXT;"
                    ).format(
                        table_name=table_name,
                        colname=sql.Identifier(sanitized_column),
                    )
                    cursor.execute(query)
                except errors.DuplicateColumn:
                    logger.debug(
                        f"Skipping insert due to DuplicateColumn, this form column has been accounted for already in the past: {sanitized_column}"
                    )
                    continue
                except Exception as e:
                    logger.error(
                        f"An error occurred while creating missing column: {sanitized_column} for {table_name}: {e}"
                    )
                    raise

    @staticmethod
    def _safe_insert(pgconn, table_name, columns, values):
        """
        Executes a safe INSERT operation into a PostgreSQL table, ensuring data integrity and preventing SQL injection.
        This method also handles conflicts by updating existing records if necessary.

        The function first checks if a row with the same primary key (_id) already exists in the table. If it does,
        and the existing row's data matches the new values, the operation is skipped. Otherwise, it performs an
        INSERT operation. If a conflict on the primary key occurs, it updates the existing row with the new values.

        Parameters
        ----------
        pgconn : psycopg Connection
            An open database connection
        table_name : str
            The name of the table where data will be inserted.
        columns : list of str
            The list of column names corresponding to the values being inserted.
        values : list
            The list of values to be inserted into the table, aligned with the columns.

        Returns
        -------
        tuple
            A tuple containing two integers: the count of rows inserted and the count of rows updated.
        """
        inserted_count = 0
        updated_count = 0

        # Check if there is an existing row that is different from the new values
        # We are doing this in order to keep track of which rows are actually updated
        # (Otherwise all existing rows would be added to updated_count)
        id_index = columns.index("_id")
        values[id_index] = str(values[id_index])
        select_query = sql.SQL("SELECT {fields} FROM {table} WHERE _id = %s").format(
            fields=sql.SQL(", ").join(map(sql.Identifier, columns)),
            table=sql.Identifier(table_name),
        )

        with pgconn.cursor() as cursor:
            cursor.execute(select_query, (values[columns.index("_id")],))
            existing_row = cursor.fetchone()

        if existing_row and list(existing_row) == values:
            # No changes, skip the update
            return inserted_count, updated_count

        query = sql.SQL(
            "INSERT INTO {table} ({fields}) VALUES ({placeholders}) "
            "ON CONFLICT (_id) DO UPDATE SET {updates} "
            # The RETURNING clause is used to determine if the row was inserted or updated.
            # xmax is a system column in PostgreSQL that stores the transaction ID of the deleting transaction.
            # If xmax is 0, it means the row was newly inserted and not updated.
            "RETURNING (xmax = 0) AS inserted"
        ).format(
            table=sql.Identifier(table_name),
            fields=sql.SQL(", ").join(map(sql.Identifier, columns)),
            placeholders=sql.SQL(", ").join(sql.Placeholder() for _ in values),
            updates=sql.SQL(", ").join(
                sql.Composed(
                    [sql.Identifier(col), sql.SQL(" = EXCLUDED."), sql.Identifier(col)]
                )
                for col in columns
                if col != "_id"
            ),
        )

        with pgconn.cursor() as cursor:
            cursor.execute(query, values)
            result = cursor.fetchone()
        if result and result[0]:
            inserted_count += 1
        else:
            updated_count += 1

        return inserted_count, updated_count

    def handle_output(self, submissions):
        """Write submissions to the table, inserting new rows and updating changed ones.

        Returns True if any row was inserted. After the call, ``self.inserted_ids``
        holds the ``_id`` of each row this call inserted, so callers can report on
        the new records.
        """
        table_name = self.table_name
        self.inserted_ids = []

        with self._get_conn() as pgconn:
            if self.use_mapping_table:
                columns_table_name = column_mapping_table_name(table_name)
                existing_fields = self._get_existing_cols(
                    pgconn, table_name, columns_table_name
                )
                existing_mappings = self._get_existing_mappings(
                    pgconn, columns_table_name
                )
            else:
                existing_fields = self._inspect_schema(pgconn, table_name)
                existing_mappings = {}

            rows = []
            original_to_sql = {}

            # Rename submissions' keys for compatability as (non-duplicate) SQL columns
            for submission in submissions:
                sanitized, updated = sanitize_sql_message(
                    submission,
                    existing_mappings,
                    reverse_properties_separated_by=self.reverse_separator,
                    str_replace=self.str_replace,
                    sep_policy=self.sep_policy,
                )
                rows.append((sanitized, existing_mappings))
                original_to_sql.update(updated)

            missing_map_keys = set()
            missing_field_keys = set()

            for sanitized, mappings in rows:
                # Identify keys in the sanitized data that are not currently supported by existing mappings
                colnames = (
                    mappings.values() if self.use_mapping_table else sanitized.keys()
                )
                missing_map_keys.update(set(sanitized.keys()) - set(mappings.values()))
                # Identify keys in existing mappings that do not exist in the database table
                # NOTE: This can occur when the database is newly created based on legacy mappings
                missing_field_keys.update(set(colnames) - set(existing_fields))
                # Identify keys in the sanitized data that do not exist in the database table
                missing_field_keys.update(set(sanitized.keys()) - set(existing_fields))

            if self.use_mapping_table and missing_map_keys:
                missing_mappings = {}
                for m in missing_map_keys:
                    # TODO: Write a test for this when it's empty
                    original = [key for key, val in original_to_sql.items() if val == m]
                    if original:
                        original = original[0]
                    else:
                        # Skip this SQL column as it has no corresponding original key to map from
                        continue
                    sql = m
                    missing_mappings[str(original)] = sql

                logger.info(
                    f"New incoming map keys missing from db: {len(missing_mappings)}"
                )

                self._create_missing_mappings(
                    pgconn, columns_table_name, missing_mappings
                )

            inserted_count = 0
            updated_count = 0

            # Use predefined schema if provided, else mutate schema dynamically
            if self.predefined_schema:
                with pgconn.cursor() as cursor:
                    self.predefined_schema(cursor, table_name)
            elif missing_field_keys:
                logger.info(
                    f"New incoming field keys missing from db: {len(missing_field_keys)}"
                )
                self._create_missing_fields(pgconn, table_name, missing_field_keys)

            logger.info(f"Attempting to write {len(rows)} submissions to the DB.")

            for row, _ in rows:
                try:
                    cols, vals = zip(*row.items())

                    # Serialize lists and dict values to JSON text
                    vals = list(vals)
                    for i in range(len(vals)):
                        value = vals[i]
                        if isinstance(value, list) or isinstance(value, dict):
                            vals[i] = json.dumps(value)

                    result_inserted_count, result_updated_count = self._safe_insert(
                        pgconn, table_name, cols, vals
                    )
                    inserted_count += result_inserted_count
                    updated_count += result_updated_count
                    if result_inserted_count:
                        self.inserted_ids.append(str(row["_id"]))

                except Exception as e:
                    logger.error(f"Error inserting data: {e}, {type(e).__name__}")

            logger.info(f"Total rows inserted: {inserted_count}")
            logger.info(f"Total rows updated: {updated_count}")

        # Return True if there were new inserts
        return inserted_count > 0
