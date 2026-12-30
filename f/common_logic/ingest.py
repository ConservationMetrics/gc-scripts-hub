# py311

"""Warehouse column resolution and row preparation for imports and connectors."""

import json

from f.common_logic.identifier_utils import sanitize_sql_columns, uniquify_sql_identifier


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


def prepare_rows(cursor, rows, mapping):
    """Build staged payloads, retaining absent keys and explicit NULLs separately."""
    payloads = [
        {mapping[key]: json_value(value) for key, value in row.items()}
        for row in rows
    ]
    _serialize_float_values(cursor, payloads)
    return payloads
