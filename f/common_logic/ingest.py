# py311

"""Shared warehouse ingestion for rows keyed by original source names."""

import json
import uuid

from psycopg import connect, errors, sql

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

SCHEMA = "dataset_importer_v2"
V2_MAX_COLUMNS = 150
MAX_ERROR_ORDINALS = 10
# Include Unicode whitespace that PostgreSQL's locale-dependent space class omits.
IDENTITY_BLANK_PATTERN = (
    "^[[:space:]\x1c-\x1f\x85\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]*$"
)
AUXILIARY_SUFFIXES = ("__columns", "__labels", "__metadata")


class ImportValidationError(ValueError):
    """An import cannot safely proceed."""


def _json_value(value):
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


def _source_fields(rows):
    source_fields = []
    seen = set()
    for row in rows:
        for field in row:
            if field not in seen:
                seen.add(field)
                source_fields.append(field)
    return source_fields


def _source_mapping(
    rows, existing_mapping=None, target_columns=None, *, protect_unmapped=False
):
    """Resolve original source names to stored columns for ordinary imports."""
    existing_mapping = existing_mapping or {}
    target_columns = set(target_columns or [])
    reverse = {}
    for source, stored in existing_mapping.items():
        if stored in reverse and reverse[stored] != source:
            raise ImportValidationError(
                f"The target dataset maps both '{reverse[stored]}' and '{source}' to '{stored}'."
            )
        reverse[stored] = source
    if protect_unmapped:
        # Reserve unmapped destinations without claiming a source spelling.
        # The sanitizer only sees string field names from the actual input.
        reserved = {object(): column for column in target_columns - reverse.keys()}
        existing_mapping = {**existing_mapping, **reserved}
    # _id is owned by the importer. Preserve an uploaded _id as ordinary data,
    # and let the shared resolver disambiguate a real source_id field if needed.
    uploaded_id_column = existing_mapping.get("_id") or uniquify_sql_identifier(
        "source_id", existing_mapping.values()
    )
    seeded_mapping = {**existing_mapping, "_id": uploaded_id_column}
    mapping = sanitize_sql_columns(
        _source_fields(rows),
        seeded_mapping,
        reverse_properties_separated_by="/",
        str_replace=[("/", "__"), ("$", "__")],
        sep_policy="underscore",
    )
    claimed_columns = set(existing_mapping.values()) | set(mapping.values())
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


def _payloads(import_id, rows, mapping):
    """Stream mapped staging rows, preserving absent keys and explicit nulls."""
    for ordinal, row in enumerate(rows, 1):
        yield (
            import_id,
            ordinal,
            json.dumps({mapping[key]: value for key, value in row.items()}),
        )


def _conninfo(db):
    """Accept either a Windmill PostgreSQL resource or a test connection string."""
    return db if isinstance(db, str) else conninfo(db)


def _quoted_table(table_name):
    return sql.SQL("{}.{}").format(sql.Identifier("public"), sql.Identifier(table_name))


def _columns_table_name(table_name):
    return column_mapping_table_name(table_name)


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


def _public_relation_exists(cursor, table_name):
    cursor.execute(
        "SELECT to_regclass(%s) IS NOT NULL",
        (_quoted_table(table_name).as_string(cursor),),
    )
    return cursor.fetchone()[0]


def _normalize_dataset_name(dataset_name, *, allow_auxiliary=False):
    if not isinstance(dataset_name, str) or not dataset_name.strip():
        raise ImportValidationError("Enter a dataset name.")
    table_name = normalize_identifier(dataset_name)
    if table_name == "_":
        raise ImportValidationError(
            "Enter a dataset name containing letters or numbers."
        )
    if not allow_auxiliary and table_name.endswith(AUXILIARY_SUFFIXES):
        raise ImportValidationError("Dataset names cannot use a reserved suffix.")
    return table_name


def _validate_editable_dataset(table_name, columns):
    """Keep editable exports within the importer's supported target schema."""
    if _normalize_dataset_name(table_name) != table_name:
        raise ImportValidationError("Choose a dataset with a Dataset Importer table name.")
    if "_gc_id" in columns:
        raise ImportValidationError(
            "This dataset already has a column named _gc_id. Editable CSV requires "
            "that name for the Guardian Connector record ID."
        )
    if len(columns) > V2_MAX_COLUMNS:
        raise ImportValidationError("Editable CSV supports up to 150 columns.")
    if any(kind not in {"text", "character varying"} for kind in columns.values()):
        raise ImportValidationError("Editable CSV requires a dataset with text columns.")


def _mapping_name_is_available(cursor, table_name, *, existing=False):
    cursor.execute(
        """SELECT table_name FROM information_schema.tables
           WHERE table_schema = 'public' AND table_type = 'BASE TABLE'"""
    )
    public_tables = [row[0] for row in cursor.fetchall()]
    mapping_name = _columns_table_name(table_name)
    if not existing and _public_relation_exists(cursor, mapping_name):
        return False
    cursor.execute("SELECT to_regclass(%s)", (f"{SCHEMA}.dataset_registry",))
    if cursor.fetchone()[0] is not None:
        cursor.execute(
            sql.SQL(
                "SELECT target_table, columns_table, status FROM {}.dataset_registry WHERE target_table = %s OR columns_table = %s"
            ).format(sql.Identifier(SCHEMA)),
            (table_name, mapping_name),
        )
        for claim in cursor.fetchall():
            if not existing or claim != (table_name, mapping_name, "active"):
                return False
    return not any(
        existing != table_name and _columns_table_name(existing) == mapping_name
        for existing in public_tables
        if not existing.endswith(AUXILIARY_SUFFIXES)
    )


def _claim_dataset_mapping(cursor, table_name, import_id, creating):
    columns_table = _columns_table_name(table_name)
    cursor.execute(
        sql.SQL(
            "SELECT target_table, columns_table, status, source_import_id FROM {}.dataset_registry WHERE target_table = %s OR columns_table = %s FOR UPDATE"
        ).format(sql.Identifier(SCHEMA)),
        (table_name, columns_table),
    )
    claimed = cursor.fetchone()
    if claimed:
        if claimed[0] != table_name or claimed[1] != columns_table:
            raise ImportValidationError(
                "This dataset name conflicts with an existing dataset. Choose another name."
            )
        if creating and claimed[3] != import_id:
            raise ImportValidationError("A dataset with this name already exists.")
        return
    if creating and _public_relation_exists(cursor, columns_table):
        raise ImportValidationError(
            "This dataset name conflicts with an existing column mapping. Choose another name."
        )
    try:
        cursor.execute(
            sql.SQL(
                "INSERT INTO {}.dataset_registry (target_table, columns_table, status, source_import_id) VALUES (%s, %s, %s, %s)"
            ).format(sql.Identifier(SCHEMA)),
            (
                table_name,
                columns_table,
                "reserved" if creating else "active",
                import_id if creating else None,
            ),
        )
    except errors.UniqueViolation as exc:
        raise ImportValidationError(
            "This dataset name conflicts with an existing dataset. Choose another name."
        ) from exc


def _dataset_is_eligible(cursor, table_name):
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


def _dataset_mapping(cursor, table_name):
    return _read_mappings(cursor, table_name)[0]


def _read_mappings(cursor, table_name):
    mapping = {}
    legacy = None
    columns_table = _columns_table_name(table_name)
    if _relation_exists(cursor, columns_table):
        for original, stored in fetch_column_mappings(
            cursor, columns_table, schema="public"
        ):
            if original is None:
                continue
            if stored == "_id":
                # Retain the old convention independently of the source mapping.
                if legacy is not None and legacy != original:
                    raise ImportValidationError(
                        "Conflicting legacy mappings. Repair the warehouse key mapping."
                    )
                legacy = original
                continue
            if original in mapping and mapping[original] != stored:
                raise ImportValidationError(
                    f"The target dataset has conflicting mappings for '{original}'."
                )
            mapping[original] = stored
    return mapping, legacy


def _ensure_dataset_mapping(cursor, table_name, mapping):
    columns_table = _columns_table_name(table_name)
    ensure_column_mapping_table(
        cursor, columns_table, schema="public", upgrade_types=True
    )
    cursor.execute(
        sql.SQL("LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE").format(
            _quoted_table(columns_table)
        )
    )
    existing, _ = _read_mappings(cursor, table_name)
    owners = {stored: original for original, stored in existing.items()}
    for original, stored in mapping.items():
        if (
            existing.get(original, stored) != stored
            or owners.get(stored, original) != original
        ):
            raise ImportValidationError(
                "The dataset column mapping changed after this import was staged. Stage the import again."
            )
        if original not in existing:
            try:
                insert_column_mapping(
                    cursor, columns_table, original, stored, schema="public"
                )
            except errors.UniqueViolation as exc:
                raise ImportValidationError(
                    f"Cannot store the source mapping for '{original}'. "
                    "Check unique constraints on the column mapping table."
                ) from exc


def _identity_stored(source_mapping, selected):
    """Resolve identity fields through the caller’s validated staging mapping."""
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


def _validate_identities(
    cursor, relation, import_id, table_name, mapping, selected, target_columns
):
    identity_columns = _identity_stored(mapping, selected)
    if any(column not in target_columns for column in identity_columns):
        raise ImportValidationError(
            "Selected identity fields do not exist in the target dataset."
        )
    for field, column in zip(selected, identity_columns):
        cursor.execute(
            sql.SQL(
                "SELECT s.row_ordinal FROM {} s "
                "WHERE s.import_id = %s AND NOT ({}) ORDER BY s.row_ordinal LIMIT %s"
            ).format(
                relation,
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
        ).format(relation, identity_expr),
        (import_id,),
    )
    if cursor.fetchone():
        raise ImportValidationError(
            "Duplicate uploaded identity combinations were found. "
            "Uploaded identity combinations must be unique."
        )
    if identity_columns == ["_id"]:
        # The warehouse primary key already guarantees target uniqueness.
        cursor.execute(
            sql.SQL(
                "SELECT 1 FROM {} s WHERE s.import_id = %s "
                "AND NOT EXISTS (SELECT 1 FROM {} t WHERE {}) LIMIT 1"
            ).format(relation, _quoted_table(table_name), _identity_condition(identity_columns)),
            (import_id,),
        )
        if cursor.fetchone():
            raise ImportValidationError(
                "An unknown _gc_id was found. Choose the dataset this CSV came from "
                "and use only IDs from the editable export."
            )
        return identity_columns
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
            _quoted_table(table_name),
            _identity_complete(identity_columns, "t"),
            target_expr,
            relation,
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


def _changes(columns, target_columns):
    """Compare only supplied cells. A column awaiting creation is initially NULL."""
    return sql.SQL(" OR ").join(
        sql.SQL("(s.payload ? {} AND (s.payload ->> {}) IS DISTINCT FROM {})").format(
            sql.Literal(column),
            sql.Literal(column),
            sql.Identifier("t", column)
            if column in target_columns
            else sql.SQL("NULL"),
        )
        for column in columns
    )


def _plan(
    cursor,
    relation,
    import_id,
    table_name,
    goal,
    mapping,
    identity_fields,
    update_policy,
    target_columns,
):
    """Plan over a staged relation with import_id, row_ordinal and JSONB payload."""
    stored_columns = list(mapping.values())
    cursor.execute(
        sql.SQL("SELECT count(*) FROM {} WHERE import_id = %s").format(relation),
        (import_id,),
    )
    staged_count = cursor.fetchone()[0]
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
    if goal in {"merge", "sync", "reimport"} and staged_count > 0:
        identity_columns = _validate_identities(
            cursor,
            relation,
            import_id,
            table_name,
            mapping,
            identity_fields or [],
            target_columns,
        )
    else:
        identity_columns = []
    if goal in {"create", "sync"} and staged_count == 0:
        raise ImportValidationError("Create and Sync imports cannot be empty.")
    target_count = matched = updates = 0
    if goal != "create":
        cursor.execute(
            sql.SQL("SELECT count(*) FROM {}").format(_quoted_table(table_name))
        )
        target_count = cursor.fetchone()[0]
    if identity_columns:
        changed = (
            _changes(stored_columns, target_columns)
            if update_policy == "imported"
            else sql.SQL("FALSE")
        )
        cursor.execute(
            sql.SQL(
                "SELECT count(*), count(*) FILTER (WHERE {}) "
                "FROM {} s JOIN {} t ON {} WHERE s.import_id = %s"
            ).format(
                changed,
                relation,
                _quoted_table(table_name),
                _identity_condition(identity_columns),
            ),
            (import_id,),
        )
        matched, updates = cursor.fetchone()
    additions = staged_count - matched
    deleted = target_count - matched if goal == "sync" else 0
    return {
        "source_count": staged_count,
        "identity_fields": identity_fields or [],
        "update_policy": update_policy,
        "deleted": deleted,
        "updated": updates,
        "added": additions,
        "columns_added": len(set(stored_columns) - set(target_columns))
        if staged_count
        else 0,
        "unchanged": target_count - deleted - updates,
        "final_count": target_count - deleted + additions,
    }


def _lock_target(cursor, table_name):
    cursor.execute(
        sql.SQL("LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE").format(
            _quoted_table(table_name)
        )
    )
    return fetch_table_columns(cursor, table_name, schema="public")


def _prepare_target(cursor, table_name, goal, mapping, *, locked_columns=None):
    """Create or extend a target and persist its field mapping in this transaction."""
    if goal == "create":
        cursor.execute(
            sql.SQL("CREATE TABLE {} (_id TEXT PRIMARY KEY)").format(
                _quoted_table(table_name)
            )
        )
        target_columns = {"_id": "text"}
    else:
        target_columns = (
            locked_columns
            if locked_columns is not None
            else _lock_target(cursor, table_name)
        )
    for column in mapping.values():
        if column not in target_columns:
            cursor.execute(
                sql.SQL("ALTER TABLE {} ADD COLUMN {} TEXT").format(
                    _quoted_table(table_name), sql.Identifier(column)
                )
            )
            target_columns[column] = "text"
    _ensure_dataset_mapping(cursor, table_name, mapping)
    return target_columns


def _update_matches(cursor, relation, import_id, table_name, columns, condition, expected):
    """Update supplied cells for matches only. Warehouse keys are immutable."""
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
        changes = _changes(columns, columns)
        cursor.execute(
            sql.SQL(
                "UPDATE {} t SET {} FROM {} s WHERE s.import_id = %s AND {} AND ({})"
            ).format(
                _quoted_table(table_name),
                assignments,
                relation,
                condition,
                changes,
            ),
            (import_id,),
        )
        if cursor.rowcount != expected:
            raise ImportValidationError(
                "The applied update count did not match the reviewed import. Review again."
            )


def _write_rows(cursor, relation, import_id, table_name, goal, mapping, plan):
    """Apply staged values under the caller's transaction and check planned counts."""
    if not plan["source_count"]:
        return
    columns = list(mapping.values())
    if goal == "reimport":
        _update_matches(
            cursor,
            relation,
            import_id,
            table_name,
            columns,
            _identity_condition(["_id"]),
            plan["updated"],
        )
        return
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
    unmatched = sql.SQL("")
    if goal in {"merge", "sync"}:
        condition = _identity_condition(
            _identity_stored(mapping, plan["identity_fields"])
        )
        unmatched = sql.SQL(" AND NOT EXISTS (SELECT 1 FROM {} t WHERE {})").format(
            _quoted_table(table_name), condition
        )
        if plan["update_policy"] == "imported":
            _update_matches(
                cursor, relation, import_id, table_name, columns, condition, plan["updated"]
            )
    cursor.execute(
        sql.SQL(
            "INSERT INTO {} ({}) SELECT {} FROM {} s WHERE s.import_id = %s{} ORDER BY s.row_ordinal"
        ).format(
            _quoted_table(table_name),
            sql.SQL(", ").join(map(sql.Identifier, insert_columns)),
            insert_values,
            relation,
            unmatched,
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
                _quoted_table(table_name),
                relation,
                condition,
            ),
            (import_id,),
        )
        if cursor.rowcount != plan["deleted"]:
            raise ImportValidationError(
                "The applied deletion count did not match the reviewed import. Review again."
            )


def _lock_dataset_name(cursor, table_name):
    # Also covers two different names whose truncated sidecar names coincide.
    cursor.execute(
        "SELECT pg_advisory_xact_lock(hashtext(%s))", (_columns_table_name(table_name),)
    )


def _scheduled_target(cursor, table_name):
    if (
        not table_name.strip()
        or table_name.endswith(AUXILIARY_SUFFIXES)
        or len(table_name.encode()) > 63
        or len(_columns_table_name(table_name).encode()) > 63
    ):
        raise ImportValidationError(
            "Choose a valid dataset name without a reserved suffix."
        )
    _lock_dataset_name(cursor, table_name)
    exists = _public_relation_exists(cursor, table_name)
    if not _mapping_name_is_available(cursor, table_name, existing=exists):
        raise ImportValidationError("The dataset or its column mapping is reserved.")
    if not exists:
        return {}
    if not _dataset_is_eligible(cursor, table_name):
        raise ImportValidationError("Choose a compatible Guardian Connector dataset.")
    return _lock_target(cursor, table_name)


def _check_unowned_field(
    cursor, relation, table_name, existing, columns, field, stored
):
    # Before V2 persisted uploaded _id mappings it could store the identifier
    # in an unowned column. Reproduce that choice even after a later batch
    # has claimed a different destination. Never infer ownership from values.
    other_fields = {key: value for key, value in existing.items() if key != field}
    candidate = _source_mapping([{field: None}], other_fields, columns)[field]
    if candidate not in columns or candidate in existing.values() or candidate == stored:
        return
    cursor.execute(
        sql.SQL(
            "SELECT 1 FROM {} t JOIN {} s ON t.{}::text = ({}) WHERE {} LIMIT 1"
        ).format(
            _quoted_table(table_name),
            relation,
            sql.Identifier(candidate),
            _identity_value(stored, "s", staged=True),
            _identity_complete([stored], "s", staged=True),
        )
    )
    if cursor.fetchone():
        raise ImportValidationError(
            f"Ambiguous {candidate}. Verify the mapping for '{field}' before retrying."
        )


def _recover_legacy_keys(cursor, relation, table_name, column, field, verified):
    """Only an incoming match under a documented legacy convention permits backfill."""
    target = _quoted_table(table_name)
    key = sql.Identifier(column)
    incoming = _identity_value(column, "s", staged=True)
    if verified:
        cursor.execute(
            sql.SQL(
                "UPDATE {} t SET {} = t._id FROM {} s "
                "WHERE t._id = ({}) AND t.{} IS NULL"
            ).format(target, key, relation, incoming, key)
        )
    cursor.execute(
        sql.SQL(
            "SELECT 1 FROM {} t JOIN {} s ON t._id = ({}) "
            "WHERE t.{} IS DISTINCT FROM t._id LIMIT 1"
        ).format(target, relation, incoming, key)
    )
    if cursor.fetchone():
        raise ImportValidationError(
            f"Conflicting legacy key for '{field}'. Verify the source mapping and "
            "repair missing or inconsistent identifiers before retrying."
        )


def _check_corroboration(cursor, relation, table_name, column, field, identity):
    # This field can veto a duplicate, never select a row for update.
    cursor.execute(
        sql.SQL(
            "SELECT 1 FROM {} s JOIN {} t ON {} WHERE NOT ({}) "
            "UNION ALL SELECT 1 FROM {} s JOIN {} t ON {} "
            "WHERE {} AND {} AND NOT ({}) "
            "UNION ALL SELECT 1 FROM {} s WHERE {} "
            "GROUP BY {} HAVING count(*) > 1 LIMIT 1"
        ).format(
            relation,
            _quoted_table(table_name),
            _identity_condition([column]),
            _identity_condition(identity),
            relation,
            _quoted_table(table_name),
            _identity_condition(identity),
            _identity_complete([column], "s", staged=True),
            _identity_complete([column], "t"),
            _identity_condition([column]),
            relation,
            _identity_complete([column], "s", staged=True),
            _identity_value(column, "s", staged=True),
        )
    )
    if cursor.fetchone():
        raise ImportValidationError(
            f"Conflicting '{field}' matches. Correct missing or inconsistent "
            "identifiers before retrying."
        )


def ingest(
    *,
    db,
    table_name,
    rows,
    identity_fields,
    strategy="merge",
    update_policy="imported",
    legacy_key_field=None,
    corroborating_field=None,
):
    """Merge prepared source dictionaries atomically, creating the dataset if needed.

    A legacy key may only be recovered for a single declared matching field.
    An optional unique corroborating field can detect conflicts but never match.
    """
    if strategy != "merge" or update_policy not in {"imported", "existing"}:
        raise ImportValidationError(
            "Choose Merge and an imported or existing update policy."
        )
    if not rows:
        raise ImportValidationError("Supply a non-empty batch.")
    if legacy_key_field is not None and identity_fields != [legacy_key_field]:
        raise ImportValidationError("Select just the legacy key field as the identity.")

    import_id = uuid.uuid4()
    relation = sql.Identifier("pg_temp", "ingest_rows")
    with connect(_conninfo(db)) as conn, conn.cursor() as cursor:
        columns = _scheduled_target(cursor, table_name)
        goal = "merge" if columns else "create"
        existing, legacy = _read_mappings(cursor, table_name)
        mapping = _source_mapping(rows, existing, columns, protect_unmapped=True)
        identity = _identity_stored(mapping, identity_fields)
        _serialize_float_values(cursor, rows)
        cursor.execute(
            "CREATE TEMP TABLE ingest_rows (import_id uuid, row_ordinal integer, "
            "payload jsonb) ON COMMIT DROP"
        )
        with cursor.copy("COPY pg_temp.ingest_rows FROM STDIN") as copy:
            for record in _payloads(import_id, rows, mapping):
                copy.write_row(record)

        cursor.execute("ANALYZE pg_temp.ingest_rows")
        unowned = columns.keys() - {"_id"} - set(existing.values())
        if unowned:
            fields = list(identity_fields) if len(identity_fields) == 1 else []
            if corroborating_field in mapping:
                fields.append(corroborating_field)
            for field in fields:
                _check_unowned_field(
                    cursor, relation, table_name, existing, columns, field, mapping[field]
                )

        columns_added = len(set(mapping.values()) - columns.keys())
        target = _prepare_target(
            cursor, table_name, goal, mapping, locked_columns=columns
        )
        if legacy_key_field is not None and columns:
            _recover_legacy_keys(
                cursor,
                relation,
                table_name,
                identity[0],
                legacy_key_field,
                legacy == legacy_key_field,
            )
        if corroborating_field in mapping:
            _check_corroboration(
                cursor,
                relation,
                table_name,
                mapping[corroborating_field],
                corroborating_field,
                identity,
            )
        plan = _plan(
            cursor,
            relation,
            import_id,
            table_name,
            strategy,
            mapping,
            identity_fields,
            update_policy,
            target,
        )
        _write_rows(cursor, relation, import_id, table_name, strategy, mapping, plan)
        return {**plan, "columns_added": columns_added, "source_mapping": mapping}
