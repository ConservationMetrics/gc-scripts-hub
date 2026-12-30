# py311

"""Transactional warehouse operations for imports and connectors."""

import json
from dataclasses import dataclass
from uuid import UUID, uuid4

from psycopg import connect, sql

from f.common_logic.db_operations import (
    column_mapping_table_name,
    conninfo,
    ensure_column_mapping_table,
    fetch_column_mappings,
    fetch_table_columns,
    insert_column_mapping,
)
from f.common_logic.identifier_utils import (
    normalize_identifier,
    sanitize_sql_columns,
    uniquify_sql_identifier,
)

MAX_ERROR_ORDINALS = 10
# Include Unicode whitespace that PostgreSQL's locale-dependent space class omits.
IDENTITY_BLANK_PATTERN = (
    "^[[:space:]\x1c-\x1f\x85\u00a0\u1680\u2000-\u200a"
    "\u2028\u2029\u202f\u205f\u3000]*$"
)
VALID_GOALS = {"create", "append", "merge", "sync"}
VALID_POLICIES = {"imported", "existing"}
AUXILIARY_SUFFIXES = ("__columns", "__labels", "__metadata")


class ImportValidationError(ValueError):
    """An import cannot safely proceed."""


def json_value(value):
    if isinstance(value, (dict, list)):
        return json.dumps(value)
    return value


def _serialize_float_values(cursor, rows):
    # The connector writer sends native floats to PostgreSQL TEXT columns. JSONB's
    # ->> instead retains trailing .0 and expands exponents, breaking exact matches.
    fields = [
        (row, key, value)
        for row in rows
        for key, value in row.items()
        if isinstance(value, float)
    ]
    if fields:
        cursor.execute(
            "SELECT unnest(%s::double precision[])::text",
            ([value for _, _, value in fields],),
        )
        for (row, key, _), (text,) in zip(fields, cursor.fetchall()):
            row[key] = text


def source_fields(rows):
    source_fields = []
    seen = set()
    for row in rows:
        for field in row:
            if field not in seen:
                seen.add(field)
                source_fields.append(field)
    return source_fields


def source_mapping(rows, existing_mapping=None, target_columns=None):
    existing_mapping = existing_mapping or {}
    target_columns = set(target_columns or [])
    reverse = {}
    for source, stored in existing_mapping.items():
        if stored in reverse and reverse[stored] != source:
            raise ImportValidationError(
                f"The target dataset maps both '{reverse[stored]}' and '{source}' to '{stored}'."
            )
        reverse[stored] = source
    # _id is owned by the importer. Preserve an uploaded _id as ordinary data,
    # and let the shared resolver disambiguate a real source_id field if needed.
    uploaded_id_column = existing_mapping.get("_id") or uniquify_sql_identifier(
        "source_id", existing_mapping.values()
    )
    seeded_mapping = {**existing_mapping, "_id": uploaded_id_column}
    mapping = sanitize_sql_columns(
        source_fields(rows),
        seeded_mapping,
        reverse_properties_separated_by="/",
        str_replace=[("/", "__"), ("$", "__")],
        sep_policy="underscore",
    )
    # A later append without _id must not claim the uploaded identity column.
    claimed_columns = set(seeded_mapping.values()) | set(mapping.values())
    for source, stored in list(mapping.items()):
        if source == "_id" or source in existing_mapping or stored in target_columns:
            continue
        legacy_stored = sanitize_sql_columns([source])[source]
        if legacy_stored in target_columns and legacy_stored not in claimed_columns:
            claimed_columns.remove(stored)
            claimed_columns.add(legacy_stored)
            mapping[source] = legacy_stored
    for source, stored in mapping.items():
        if stored == "_id":
            raise ImportValidationError("'_id' is reserved for internal row identity.")
        if stored in {"g__type", "g__coordinates"} and source != stored:
            raise ImportValidationError(
                f"Column '{source}' conflicts with reserved geometry column '{stored}'."
            )
        reverse[stored] = source
    return mapping


def prepare_rows(cursor, rows, mapping):
    """Build staged payloads, retaining absent keys and explicit NULLs separately."""
    payloads = [
        {mapping[key]: json_value(value) for key, value in row.items()}
        for row in rows
    ]
    _serialize_float_values(cursor, payloads)
    return payloads


def connection_info(db):
    """Accept either a Windmill PostgreSQL resource or a test connection string."""
    return db if isinstance(db, str) else conninfo(db)


def quoted_table(table_name):
    return sql.SQL("{}.{}").format(sql.Identifier("public"), sql.Identifier(table_name))


def _relation_exists(cursor, table_name):
    cursor.execute(
        """SELECT EXISTS (
            SELECT 1 FROM information_schema.tables
            WHERE table_schema = 'public' AND table_name = %s
            AND table_type = 'BASE TABLE'
        )""",
        (table_name,),
    )
    return cursor.fetchone()[0]


def public_relation_exists(cursor, table_name):
    cursor.execute(
        "SELECT to_regclass('public.' || quote_ident(%s)) IS NOT NULL", (table_name,)
    )
    return cursor.fetchone()[0]


def normalize_dataset_name(dataset_name, *, allow_auxiliary=False):
    if not isinstance(dataset_name, str) or not dataset_name.strip():
        raise ImportValidationError("Enter a dataset name.")
    table_name = normalize_identifier(dataset_name)
    if table_name == "_":
        raise ImportValidationError("Enter a dataset name containing letters or numbers.")
    if not allow_auxiliary and table_name.endswith(AUXILIARY_SUFFIXES):
        raise ImportValidationError("Dataset names cannot use a reserved suffix.")
    return table_name


def mapping_name_is_available(cursor, table_name, *, allow_existing=False):
    cursor.execute(
        """SELECT table_name FROM information_schema.tables
           WHERE table_schema = 'public' AND table_type = 'BASE TABLE'"""
    )
    public_tables = [row[0] for row in cursor.fetchall()]
    mapping_name = column_mapping_table_name(table_name)
    if not allow_existing and public_relation_exists(cursor, mapping_name):
        return False
    cursor.execute("SELECT to_regclass(%s)", ("dataset_importer_v2.dataset_registry",))
    if cursor.fetchone()[0] is not None:
        cursor.execute(
            sql.SQL(
                """SELECT target_table, columns_table, status
                   FROM dataset_importer_v2.dataset_registry
                   WHERE target_table = %s OR columns_table = %s"""
            ),
            (table_name, mapping_name),
        )
        for claim in cursor.fetchall():
            if not allow_existing or claim != (table_name, mapping_name, "active"):
                return False
    return not any(
        existing != table_name and column_mapping_table_name(existing) == mapping_name
        for existing in public_tables
        if not existing.endswith(AUXILIARY_SUFFIXES)
    )


def dataset_is_eligible(cursor, table_name):
    if table_name.endswith(AUXILIARY_SUFFIXES):
        return False
    cursor.execute(
        """SELECT EXISTS (
            SELECT 1
            FROM information_schema.columns c
            JOIN pg_catalog.pg_class t ON t.relname = c.table_name
            JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
            WHERE c.table_schema = 'public' AND c.table_name = %s
            AND c.column_name = '_id' AND c.data_type IN ('text', 'character varying')
            AND n.nspname = 'public' AND t.relkind = 'r'
            AND EXISTS (
                SELECT 1
                FROM pg_catalog.pg_constraint con
                WHERE con.conrelid = t.oid AND con.contype = 'p'
                AND con.conkey = ARRAY[c.ordinal_position::smallint]
            )
        )""",
        (table_name,),
    )
    return cursor.fetchone()[0]


def dataset_mapping(cursor, table_name):
    mapping = {}
    columns_table = column_mapping_table_name(table_name)
    if _relation_exists(cursor, columns_table):
        for original, stored in fetch_column_mappings(cursor, columns_table, schema="public"):
            if original is None or original == "_id":
                continue
            if original in mapping and mapping[original] != stored:
                raise ImportValidationError(
                    f"The target dataset has conflicting mappings for '{original}'."
                )
            mapping[original] = stored
    return mapping


def _ensure_dataset_mapping(cursor, table_name, mapping):
    columns_table = column_mapping_table_name(table_name)
    ensure_column_mapping_table(
        cursor, columns_table, schema="public", upgrade_types=True
    )
    cursor.execute(
        sql.SQL("LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE").format(
            quoted_table(columns_table)
        )
    )
    for original, stored in mapping.items():
        if original == "_id":
            continue
        cursor.execute(
            sql.SQL(
                "SELECT original_column, sql_column FROM {} WHERE original_column = %s OR sql_column = %s"
            ).format(quoted_table(columns_table)),
            (original, stored),
        )
        matches = cursor.fetchall()
        if any(row != (original, stored) for row in matches):
            raise ImportValidationError(
                "The dataset column mapping changed after this import was staged. Stage the import again."
            )
        if not matches:
            insert_column_mapping(cursor, columns_table, original, stored, schema="public")


@dataclass(frozen=True)
class Batch:
    """One set of staged payloads in a persistent or transaction-local table."""

    table: sql.Identifier
    import_id: UUID | str


def stage_rows(cursor, batch, rows, mapping):
    """Stage mapped payloads in the caller's transaction, keeping source order."""
    import_id = batch.import_id
    cursor.executemany(
        sql.SQL(
            "INSERT INTO {} (import_id, row_ordinal, payload) VALUES (%s, %s, %s)"
        ).format(batch.table),
        (
            (import_id, ordinal, json.dumps(payload))
            for ordinal, payload in enumerate(prepare_rows(cursor, rows, mapping), 1)
        ),
    )


def _identity_stored(source_mapping, selected):
    if not selected or len(selected) > 3 or len(set(selected)) != len(selected):
        raise ImportValidationError(
            "Select one to three distinct record identity fields."
        )
    missing = [field for field in selected if field not in source_mapping]
    if missing:
        raise ImportValidationError(
            "Selected identity fields are not present in the import."
        )
    return [source_mapping[field] for field in selected]


def _identity_value(column, alias, *, staged=False):
    if staged:
        return sql.SQL("{}.payload ->> {}").format(
            sql.Identifier(alias), sql.Literal(column)
        )
    return sql.Identifier(alias, column)


def _identity_complete(identity_columns, alias, *, staged=False):
    # Test completeness without changing the stored text used for equality.
    return sql.SQL(" AND ").join(
        sql.SQL("COALESCE(({}) !~ {}, FALSE)").format(
            _identity_value(column, alias, staged=staged),
            sql.Literal(IDENTITY_BLANK_PATTERN),
        )
        for column in identity_columns
    )


def _identity_condition(identity_columns, staged_alias="s", target_alias="t"):
    return sql.SQL(" AND ").join(
        [
            _identity_complete(identity_columns, staged_alias, staged=True),
            _identity_complete(identity_columns, target_alias),
            *[
                sql.SQL("({}) = {}").format(
                    _identity_value(column, staged_alias, staged=True),
                    _identity_value(column, target_alias),
                )
                for column in identity_columns
            ],
        ]
    )


def validate_incoming(cursor, batch, mapping, selected, *, target_columns=None):
    import_id = batch.import_id
    identity_columns = _identity_stored(mapping, selected)
    if target_columns is not None and any(
        column not in target_columns for column in identity_columns
    ):
        raise ImportValidationError(
            "Selected identity fields do not exist in the target dataset."
        )
    for field, column in zip(selected, identity_columns):
        cursor.execute(
            sql.SQL(
                "SELECT s.row_ordinal FROM {} s "
                "WHERE s.import_id = %s AND NOT ({}) ORDER BY s.row_ordinal LIMIT %s"
            ).format(
                batch.table,
                _identity_complete([column], "s", staged=True),
            ),
            (import_id, MAX_ERROR_ORDINALS + 1),
        )
        ordinals = [row[0] for row in cursor.fetchall()]
        if ordinals:
            affected = ", ".join(map(str, ordinals[:MAX_ERROR_ORDINALS]))
            if len(ordinals) > MAX_ERROR_ORDINALS:
                affected += ", …"
            raise ImportValidationError(
                f"Incomplete uploaded identity in selected field '{field}' at "
                f"staged record ordinal(s): {affected}. Every selected identity "
                "field must be present and cannot be null, empty, or whitespace-only."
            )
    identity_expr = sql.SQL(", ").join(
        _identity_value(column, "s", staged=True) for column in identity_columns
    )
    cursor.execute(
        sql.SQL(
            "SELECT 1 FROM {} s WHERE s.import_id = %s "
            "GROUP BY {} HAVING count(*) > 1 LIMIT 1"
        ).format(batch.table, identity_expr),
        (import_id,),
    )
    if cursor.fetchone():
        raise ImportValidationError(
            "Duplicate uploaded identity combinations were found. "
            "Uploaded identity combinations must be unique."
        )
    return identity_columns


def _validate_identities(cursor, batch, table_name, mapping, selected):
    import_id = batch.import_id
    target_columns = fetch_table_columns(cursor, table_name, schema="public")
    identity_columns = validate_incoming(
        cursor, batch, mapping, selected, target_columns=target_columns
    )
    target_expr = sql.SQL(", ").join(
        _identity_value(column, "t") for column in identity_columns
    )
    cursor.execute(
        sql.SQL(
            "SELECT 1 FROM (SELECT {} FROM {} t WHERE {} "
            "GROUP BY {} HAVING count(*) > 1) t "
            "WHERE EXISTS (SELECT 1 FROM {} s "
            "WHERE s.import_id = %s AND {}) LIMIT 1"
        ).format(
            target_expr,
            quoted_table(table_name),
            _identity_complete(identity_columns, "t"),
            target_expr,
            batch.table,
            _identity_condition(identity_columns),
        ),
        (import_id,),
    )
    if cursor.fetchone():
        raise ImportValidationError(
            "Multiple existing records in the target dataset match an uploaded "
            "identity. Matching target identity combinations must be unambiguous "
            "under either update policy."
        )
    return identity_columns


def plan_batch(
    cursor, batch, table_name, mapping, goal, identity_fields, update_policy,
    *, max_columns=None,
):
    """Validate a staged batch and compute operation counts without writing."""
    if goal not in VALID_GOALS:
        raise ImportValidationError("Choose Create, Append, Merge, or Sync.")
    if update_policy not in VALID_POLICIES:
        raise ImportValidationError("Choose an update policy.")
    import_id = batch.import_id
    stored_columns = list(mapping.values())
    target_columns = fetch_table_columns(cursor, table_name, schema="public")
    cursor.execute(
        sql.SQL("SELECT count(*) FROM {} WHERE import_id = %s").format(
            batch.table
        ),
        (import_id,),
    )
    staged_count = cursor.fetchone()[0]
    geometry_counts = None
    geometry_type_column = mapping.get("g__type")
    geometry_coordinates_column = mapping.get("g__coordinates")
    if geometry_type_column and geometry_coordinates_column:
        cursor.execute(
            sql.SQL(
                """SELECT
                    count(*) FILTER (WHERE payload ->> {} IS NOT NULL AND payload ->> {} IS NOT NULL),
                    count(*) FILTER (WHERE payload ->> {} IS NULL OR payload ->> {} IS NULL)
                FROM {} WHERE import_id = %s"""
            ).format(
                sql.Literal(geometry_type_column),
                sql.Literal(geometry_coordinates_column),
                sql.Literal(geometry_type_column),
                sql.Literal(geometry_coordinates_column),
                batch.table,
            ),
            (import_id,),
        )
        geometry_counts = cursor.fetchone()
    incompatible = [
        column
        for column in stored_columns
        if column in target_columns
        and target_columns[column] not in {"text", "character varying"}
    ]
    if incompatible and staged_count > 0:
        raise ImportValidationError(
            "Dataset Importer can only update existing text columns: "
            + ", ".join(incompatible)
        )
    if goal in {"merge", "sync"} and staged_count > 0:
        identity_columns = _validate_identities(
            cursor, batch, table_name, mapping, identity_fields or []
        )
    else:
        identity_columns = []
    if (
        staged_count > 0
        and goal != "create"
        and max_columns is not None
        and len(set(target_columns) | set(stored_columns)) > max_columns
    ):
        raise ImportValidationError(f"The final dataset would exceed {max_columns} columns.")
    if goal in {"create", "sync"} and staged_count == 0:
        raise ImportValidationError("Create and Sync imports cannot be empty.")
    additions = updates = deleted = unchanged = 0
    new_columns = (
        len(set(stored_columns) - set(target_columns)) if staged_count > 0 else 0
    )
    if goal == "create":
        additions = staged_count
    elif goal == "append":
        additions = staged_count
        cursor.execute(
            sql.SQL("SELECT count(*) FROM {}").format(quoted_table(table_name))
        )
        unchanged = cursor.fetchone()[0]
    elif staged_count == 0:
        cursor.execute(
            sql.SQL("SELECT count(*) FROM {}").format(quoted_table(table_name))
        )
        unchanged = cursor.fetchone()[0]
    else:
        condition = _identity_condition(identity_columns)
        cursor.execute(
            sql.SQL(
                "SELECT count(*) FROM {} s WHERE s.import_id = %s AND NOT EXISTS (SELECT 1 FROM {} t WHERE {})"
            ).format(batch.table, quoted_table(table_name), condition),
            (import_id,),
        )
        additions = cursor.fetchone()[0]
        if update_policy == "imported":
            comparable = [column for column in stored_columns if column != "_id"]
            if comparable:
                changes = sql.SQL(" OR ").join(
                    (
                        sql.SQL(
                            "(s.payload ? {} AND (s.payload ->> {}) IS DISTINCT FROM t.{})"
                        ).format(
                            sql.Literal(column),
                            sql.Literal(column),
                            sql.Identifier(column),
                        )
                        if column in target_columns
                        else sql.SQL(
                            "(s.payload ? {} AND (s.payload ->> {}) IS NOT NULL)"
                        ).format(sql.Literal(column), sql.Literal(column))
                    )
                    for column in comparable
                )
                cursor.execute(
                    sql.SQL(
                        "SELECT count(*) FROM {} s JOIN {} t ON {} WHERE s.import_id = %s AND ({})"
                    ).format(
                        batch.table,
                        quoted_table(table_name),
                        condition,
                        changes,
                    ),
                    (import_id,),
                )
                updates = cursor.fetchone()[0]
        cursor.execute(
            sql.SQL(
                "SELECT count(*) FROM {} s JOIN {} t ON {} WHERE s.import_id = %s"
            ).format(batch.table, quoted_table(table_name), condition),
            (import_id,),
        )
        matched = cursor.fetchone()[0]
        if goal == "sync":
            cursor.execute(
                sql.SQL(
                    "SELECT count(*) FROM {} t WHERE NOT EXISTS (SELECT 1 FROM {} s WHERE s.import_id = %s AND {})"
                ).format(
                    quoted_table(table_name), batch.table, condition
                ),
                (import_id,),
            )
            deleted = cursor.fetchone()[0]
        unchanged = matched - updates
        if goal == "merge":
            cursor.execute(
                sql.SQL(
                    "SELECT count(*) FROM {} t WHERE NOT EXISTS (SELECT 1 FROM {} s WHERE s.import_id = %s AND {})"
                ).format(
                    quoted_table(table_name), batch.table, condition
                ),
                (import_id,),
            )
            unchanged += cursor.fetchone()[0]
    preview = {
        "source_count": staged_count,
        "identity_fields": identity_fields or [],
        "update_policy": update_policy,
        "deleted": deleted,
        "updated": updates,
        "added": additions,
        "columns_added": new_columns,
        "unchanged": unchanged,
        "final_count": unchanged + updates + additions,
    }
    if geometry_counts is not None:
        preview["geometry_valid"] = geometry_counts[0]
        preview["geometry_invalid"] = geometry_counts[1]
    return preview


def lock_target(cursor, table_name):
    """Prevent concurrent writers until the caller ends its transaction."""
    cursor.execute(
        sql.SQL("LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE").format(
            quoted_table(table_name)
        )
    )


def apply_batch(cursor, batch, table_name, mapping, goal, plan):
    """Apply a plan under the caller's target lock and verify affected counts."""
    import_id = batch.import_id
    stored_columns = list(mapping.values())
    empty_noop = plan.get("source_count") == 0 and goal in {
        "append",
        "merge",
    }
    if goal == "create":
        cursor.execute(
            sql.SQL("CREATE TABLE {} (_id TEXT PRIMARY KEY)").format(
                quoted_table(table_name)
            )
        )
        target_columns = {"_id": "text"}
    else:
        target_columns = fetch_table_columns(cursor, table_name, schema="public")
    if goal in {"merge", "sync"} and not empty_noop:
        _validate_identities(
            cursor, batch, table_name, mapping, plan["identity_fields"]
        )
    if not empty_noop:
        for column in stored_columns:
            if column not in target_columns:
                cursor.execute(
                    sql.SQL("ALTER TABLE {} ADD COLUMN {} TEXT").format(
                        quoted_table(table_name), sql.Identifier(column)
                    )
                )
                target_columns[column] = "text"
        _ensure_dataset_mapping(cursor, table_name, mapping)
    columns = [column for column in stored_columns if column in target_columns]
    insert_columns = ["_id", *columns]
    insert_values = sql.SQL(", ").join(
        [
            sql.SQL("md5(s.import_id::text || ':' || s.row_ordinal::text)"),
            *[
                sql.SQL("s.payload ->> {}").format(sql.Literal(column))
                for column in columns
            ],
        ]
    )
    insert_statement = sql.SQL(
        "INSERT INTO {} ({}) SELECT {} FROM {} s WHERE s.import_id = %s ORDER BY s.row_ordinal"
    ).format(
        quoted_table(table_name),
        sql.SQL(", ").join(map(sql.Identifier, insert_columns)),
        insert_values,
        batch.table,
    )
    identity_columns = (
        [] if empty_noop else [mapping[field] for field in plan["identity_fields"]]
    )
    if goal in {"create", "append"}:
        cursor.execute(insert_statement, (import_id,))
        if cursor.rowcount != plan["added"]:
            raise ImportValidationError(
                "The applied row count did not match the reviewed import. Review again."
            )
    elif not identity_columns:
        pass
    else:
        condition = _identity_condition(identity_columns)
        if plan["update_policy"] == "imported":
            assignments = sql.SQL(", ").join(
                sql.SQL(
                    "{} = CASE WHEN s.payload ? {} THEN s.payload ->> {} ELSE t.{} END"
                ).format(
                    sql.Identifier(column),
                    sql.Literal(column),
                    sql.Literal(column),
                    sql.Identifier(column),
                )
                for column in columns
                if column != "_id"
            )
            if assignments:
                changes = sql.SQL(" OR ").join(
                    sql.SQL(
                        "(s.payload ? {} AND (s.payload ->> {}) IS DISTINCT FROM t.{})"
                    ).format(
                        sql.Literal(column),
                        sql.Literal(column),
                        sql.Identifier(column),
                    )
                    for column in columns
                    if column != "_id"
                )
                cursor.execute(
                    sql.SQL(
                        "UPDATE {} t SET {} FROM {} s WHERE s.import_id = %s AND {} AND ({})"
                    ).format(
                        quoted_table(table_name),
                        assignments,
                        batch.table,
                        condition,
                        changes,
                    ),
                    (import_id,),
                )
                if cursor.rowcount != plan["updated"]:
                    raise ImportValidationError(
                        "The applied update count did not match the reviewed import. Review again."
                    )
        cursor.execute(
            sql.SQL(
                "INSERT INTO {} ({}) SELECT {} FROM {} s WHERE s.import_id = %s AND NOT EXISTS (SELECT 1 FROM {} t WHERE {}) ORDER BY s.row_ordinal"
            ).format(
                quoted_table(table_name),
                sql.SQL(", ").join(map(sql.Identifier, insert_columns)),
                insert_values,
                batch.table,
                quoted_table(table_name),
                condition,
            ),
            (import_id,),
        )
        if cursor.rowcount != plan["added"]:
            raise ImportValidationError(
                "The applied row count did not match the reviewed import. Review again."
            )
        if goal == "sync":
            cursor.execute(
                sql.SQL(
                    "DELETE FROM {} t WHERE NOT EXISTS (SELECT 1 FROM {} s WHERE s.import_id = %s AND {})"
                ).format(
                    quoted_table(table_name),
                    batch.table,
                    condition,
                ),
                (import_id,),
            )
            if cursor.rowcount != plan["deleted"]:
                raise ImportValidationError(
                    "The applied deletion count did not match the reviewed import. Review again."
                )


def ingest(
    db,
    table_name,
    rows,
    *,
    strategy="merge",
    identity_fields=None,
    update_policy="imported",
    prepare_target=None,
):
    """Write prepared records atomically and return V2 change counts.

    Pass a Windmill PostgreSQL resource or connection string, the exact public
    table name, and dictionaries keyed by original source field names. Merge
    creates a missing dataset after checking the same one to three identity
    fields required on retries. Append requires an existing table. Create
    requires a new table. Sync deletes unmatched rows and rejects empty input.

    With imported values preferred, omitted keys preserve existing values,
    None clears a value and "" stores empty text. The existing policy leaves
    matches untouched. The optional prepare_target(cursor, name, mapping, rows)
    hook may reconcile historical keys on an existing, locked Merge target
    before matching. It must leave primary keys and mappings intact and return
    the number of added columns, if any. Exceptions roll back the entire write.
    """
    if strategy not in VALID_GOALS:
        raise ImportValidationError("Choose Create, Append, Merge, or Sync.")
    if update_policy not in VALID_POLICIES:
        raise ImportValidationError("Choose an update policy.")
    if (
        not table_name.strip()
        or len(table_name.encode()) > 63
        or len(column_mapping_table_name(table_name).encode()) > 63
        or table_name.endswith(AUXILIARY_SUFFIXES)
    ):
        raise ImportValidationError("Invalid or reserved dataset name.")
    if prepare_target and strategy != "merge":
        raise ImportValidationError("Target preparation requires Merge.")
    if isinstance(identity_fields, str):
        raise ImportValidationError("Supply a list of identity fields.")
    selected = list(identity_fields or []) if strategy in {"merge", "sync"} else []
    rows = list(rows)
    with connect(connection_info(db)) as conn, conn.cursor() as cursor:
        exists = public_relation_exists(cursor, table_name)
        if exists:
            if strategy == "create" or not dataset_is_eligible(cursor, table_name):
                raise ImportValidationError(
                    "The dataset already exists or is incompatible."
                )
            lock_target(cursor, table_name)
        elif strategy not in {"create", "merge"} or not rows:
            raise ImportValidationError(
                "Select an existing dataset for this operation."
            )
        if not mapping_name_is_available(cursor, table_name, allow_existing=exists):
            raise ImportValidationError(
                "The dataset name or column mapping is reserved."
            )

        mapping = source_mapping(
            rows,
            dataset_mapping(cursor, table_name) if exists else {},
            fetch_table_columns(cursor, table_name, schema="public") if exists else {},
        )
        # A private relation keeps script runs independent of upload sessions.
        cursor.execute("""CREATE TEMP TABLE ingest_rows (
            import_id UUID NOT NULL, row_ordinal INTEGER PRIMARY KEY,
            payload JSONB NOT NULL
        ) ON COMMIT DROP""")
        batch = Batch(sql.Identifier("pg_temp", "ingest_rows"), uuid4())
        stage_rows(cursor, batch, rows, mapping)
        extra_columns = 0
        if strategy == "merge" and not exists:
            validate_incoming(cursor, batch, mapping, selected)
        if prepare_target and exists and rows:
            extra_columns = prepare_target(cursor, table_name, mapping, rows) or 0

        goal = strategy if exists else "create"
        plan = plan_batch(
            cursor, batch, table_name, mapping, goal, selected, update_policy
        )
        apply_batch(cursor, batch, table_name, mapping, goal, plan)
        counts = {
            key: plan[key]
            for key in (
                "added",
                "updated",
                "deleted",
                "unchanged",
                "columns_added",
                "final_count",
            )
        }
        counts["columns_added"] += extra_columns
        return counts
