# requirements:
# psycopg[binary]
# requests~=2.32

import ast
import csv
import hashlib
import json
import logging
from pathlib import Path
from typing import Literal, TypedDict

import requests
from psycopg import sql

from f.common_logic.db_operations import (
    DynSelect_existing_db_table_name,
    StructuredDBWriter,
    column_mapping_table_name,
    conninfo,
    fetch_column_mappings,
    fetch_table_columns,
    postgresql,
    resolve_db_table_name,
)
from f.common_logic.db_operations import (
    existing_db_table_name as list_dataset_tables,
)
from f.common_logic.file_operations import save_data_to_file
from f.common_logic.ingest import ingest, public_relation_exists


# https://hub.windmill.dev/resource_types/193/kobotoolbox_account
class kobotoolbox(TypedDict):
    server_url: str
    api_key: str


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def existing_db_table_name(db: postgresql | None = None, **_):
    """Windmill dynamic select. Defined here so the `db` resource is resolved."""
    return list_dataset_tables(db)


def main(
    kobotoolbox: kobotoolbox,
    form_id: str,
    db: postgresql,
    db_table_name: str | None = None,
    attachment_root: str = "/persistent-storage/datalake",
    destination_action: Literal[
        "create_new_dataset", "use_existing_dataset"
    ] = "create_new_dataset",
    existing_db_table_name: DynSelect_existing_db_table_name | None = None,
):
    db_table_name = resolve_db_table_name(
        db, destination_action, db_table_name, existing_db_table_name
    )
    kobo_server_base_url = kobotoolbox["server_url"]
    kobo_api_key = kobotoolbox["api_key"]

    headers = {
        "Authorization": f"Token {kobo_api_key}",
        "Accept": "application/json, text/javascript, */*; q=0.01",
    }

    form_metadata = download_form_metadata(
        kobo_server_base_url, headers, form_id, db_table_name, attachment_root
    )

    form_labels = extract_form_labels(form_metadata)

    form_responses, form_name, form_languages = download_form_responses_and_attachments(
        headers, form_metadata, db_table_name, attachment_root
    )

    transformed_form_responses = transform_kobotoolbox_form_data(
        form_responses,
        form_name=form_name,
        form_languages=form_languages,
    )

    save_path = Path(attachment_root) / db_table_name
    if transformed_form_responses:
        save_data_to_file(
            transformed_form_responses,
            db_table_name,
            save_path,
            file_type="csv",
        )

        # Read the actual artifact to keep the CSV union of fields, JSON
        # serialization and explicit empty cells. Never synthesize row IDs.
        with (save_path / f"{db_table_name}.csv").open(
            encoding="utf-8", newline=""
        ) as stream:
            rows = [
                {key: value or None for key, value in row.items()}
                for row in csv.DictReader(stream)
            ]
        if any(not (row.get("_id") or "").isdecimal() for row in rows):
            raise ValueError("Every Kobo submission needs a numeric _id.")
        ingest(
            db,
            db_table_name,
            rows,
            strategy="merge",
            identity_fields=["_id"],
            update_policy="imported",
            prepare_target=_prepare_kobo_target,
        )
        logger.info(
            f"KoboToolbox responses successfully written to database table: [{db_table_name}]"
        )
    else:
        logger.warning(
            f"No submissions returned; skipping database write for table: [{db_table_name}]"
        )

    # If form_labels is empty, there were no translatable labels found in metadata
    if form_labels:
        kobo_translations_writer = StructuredDBWriter(
            conninfo(db), db_table_name, suffix="labels"
        )
        kobo_translations_writer.handle_output(form_labels)
        logger.info(
            f"KoboToolbox form labels successfully written to database table: [{db_table_name}__labels]"
        )


def _prepare_kobo_target(cursor, table_name, mapping, rows):
    """Recover verified legacy submission IDs under the shared target lock."""
    table = sql.Identifier("public", table_name)
    columns = fetch_table_columns(cursor, table_name, schema="public")
    sidecar = column_mapping_table_name(table_name)
    has_mapping = public_relation_exists(cursor, sidecar)
    historical = (
        dict(fetch_column_mappings(cursor, sidecar, schema="public"))
        if has_mapping
        else {}
    )
    legacy = historical.get("_id") == "_id"

    def existing(field):
        name = mapping.get(field, historical.get(field))
        return sql.Identifier(name) if name in columns else sql.SQL("NULL::text")

    # The old writer mapped _id to itself. Its sidecar can survive a V2
    # append, so also require row provenance and an exact incoming API ID.
    incoming = {row["_id"]: row.get("meta/rootUuid") for row in rows}
    roots = {value for value in incoming.values() if value}
    cursor.execute(
        sql.SQL(
            """SELECT _id, {source}, {origin}, {root} FROM {table}
            WHERE _id = ANY(%s) OR {source} = ANY(%s) OR {root} = ANY(%s)
               OR (NULLIF({source}, '') IS NULL AND
                   ({origin} = 'KoboToolbox' OR NULLIF({root}, '') IS NOT NULL))"""
        ).format(
            table=table,
            source=existing("_id"),
            origin=existing("data_source"),
            root=existing("meta/rootUuid"),
        ),
        (list(incoming), list(incoming), list(roots)),
    )
    recover = []
    for key, source, origin, root in cursor:
        if source:
            # A mixed table can already contain V2 rows with generated keys.
            if not has_mapping or (legacy and key.isdecimal() and source != key):
                raise ValueError("Cannot verify the mapped Kobo submission ID.")
            submission = source
        elif legacy and origin == "KoboToolbox" and key.isdecimal():
            submission = key
            if key in incoming:
                recover.append(key)
        else:
            raise ValueError(
                "Cannot verify historical Kobo submission IDs. Reconcile the "
                "mapped _id column with a trusted Kobo export before retrying."
            )

        # Root UUIDs are optional corroboration, never a second match key.
        expected = incoming.get(submission)
        if root and root != expected and (expected or root in roots):
            raise ValueError("Cannot verify conflicting Kobo ID and root UUID.")

    source_id = sql.Identifier(mapping["_id"])
    add_column = mapping["_id"] not in columns
    if add_column:
        if not legacy:
            cursor.execute(sql.SQL("SELECT 1 FROM {} LIMIT 1").format(table))
            if cursor.fetchone():
                raise ValueError(
                    "Existing dataset has no verified Kobo identity column."
                )
        cursor.execute(
            sql.SQL("ALTER TABLE {} ADD COLUMN {} TEXT").format(table, source_id)
        )
    if recover:
        cursor.execute(
            sql.SQL("UPDATE {} SET {} = _id WHERE _id = ANY(%s)").format(
                table, source_id
            ),
            (recover,),
        )
    return int(add_column)


def download_form_metadata(
    server_base_url, headers, form_id, db_table_name, attachment_root
):
    """
    Downloads form metadata from the KoboToolbox server and saves it to a JSON file.

    The metadata is saved to disk intentionally (not as a temporary artifact),
    as it may have value for future processes beyond immediate label extraction.
    The saved file includes additional metadata information about the form such as sector,
    country, field properties, and more.

    This file does **not** contain sensitive secrets. The only identifiers it includes are the
    KoboToolbox username (typically public-facing) and the form ID.

    Parameters
    ----------
    server_base_url : str
        The base URL of the KoboToolbox server.
    headers : dict
        HTTP headers for the request, including authorization.
    form_id : str
        The unique identifier of the form.
    db_table_name : str
        The name of the database table where metadata will be associated.
    attachment_root : str
        The root directory path where the metadata JSON file will be saved.

    Returns
    -------
    dict
        The form metadata as a dictionary.
    """
    form_uri = f"{server_base_url}/api/v2/assets/{form_id}/"
    form_metadata_response = requests.get(form_uri, headers=headers)
    form_metadata_response.raise_for_status()
    form_metadata = form_metadata_response.json()

    # Save the form metadata to a JSON file on the datalake
    save_path = Path(attachment_root) / db_table_name
    save_data_to_file(
        form_metadata,
        f"{db_table_name}_metadata",
        save_path,
        "json",
    )

    logger.info(
        f"Form metadata extracted, and saved to: {save_path}/{db_table_name}_metadata.json"
    )

    return form_metadata


def extract_form_labels(form_metadata):
    """
    Extracts and prepares normalized labels for form questions and choices from the provided form metadata.
    This function is designed to create a lookup table for form translations.

    If no labels are found in the metadata, returns an empty list.

    Choice rows are expanded once per survey question that references their
    ``list_name`` via ``select_from_list_name``, so reused choice values remain
    unambiguous when joined on ``question_name``.

    Parameters
    ----------
    form_metadata : dict
        A dictionary containing metadata of the form, including content and translations.

    Returns
    -------
    list of dict
        A list of dictionaries, each representing a label for a form item with the following keys:
        - '_id': A unique identifier for the item-language tuple, generated using an MD5 hash.
        - 'type': The type of the item, either 'survey' or 'choices'.
        - 'question_name': For choices, the survey question that uses this choice list;
          ``None`` for survey rows (and orphan choices with no referencing question).
        - 'name': The name of the form item.
        - 'language': The language code of the label (e.g., 'en', 'es').
        - 'label': The label text in the specified language.
    """
    content = form_metadata.get("content", {})
    translations = content.get("translations", [])
    survey_items = content.get("survey", [])
    choice_items = content.get("choices", [])

    list_to_questions = {}
    for item in survey_items:
        list_name = item.get("select_from_list_name")
        if not list_name:
            continue
        question_name = item.get("name", item.get("$autoname"))
        list_to_questions.setdefault(list_name, []).append(question_name)

    def _append_row(rows, *, type_, question_name, name, language, label):
        row = {
            "type": type_,
            "question_name": question_name,
            "name": name,
            "language": language,
            "label": label,
        }
        hash_input = json.dumps(row, sort_keys=True).encode("utf-8")
        row["_id"] = hashlib.md5(hash_input).hexdigest()
        rows.append(row)

    def _emit_item_labels(rows, *, section, item, language, label):
        name = item.get("name", item.get("$autoname"))
        if section == "survey":
            _append_row(
                rows,
                type_=section,
                question_name=None,
                name=name,
                language=language,
                label=label,
            )
            return

        question_names = list_to_questions.get(item.get("list_name"), [None])
        for question_name in question_names:
            _append_row(
                rows,
                type_=section,
                question_name=question_name,
                name=name,
                language=language,
                label=label,
            )

    rows = []

    if not translations or translations == [None]:
        for section, items in (("survey", survey_items), ("choices", choice_items)):
            for item in items:
                label = item.get("label", [None])[0]
                _emit_item_labels(
                    rows, section=section, item=item, language=None, label=label
                )
        return rows

    lang_codes = [
        lang[lang.find("(") + 1 : lang.find(")")]
        for lang in translations
        if isinstance(lang, str) and "(" in lang and ")" in lang
    ]

    for section, items in (("survey", survey_items), ("choices", choice_items)):
        for item in items:
            labels = item.get("label", [])
            for i, code in enumerate(lang_codes):
                if i < len(labels):
                    _emit_item_labels(
                        rows,
                        section=section,
                        item=item,
                        language=code,
                        label=labels[i],
                    )

    return rows


def _download_submission_attachments(
    submission, db_table_name, attachment_root, headers
):
    """Download and save attachments from a form submission.

    Parameters
    ----------
    submission : dict
        The form submission data
    attachment_root : str
        The base directory where attachments will be stored.
    headers : dict
        HTTP headers required for downloading the attachments.

    Returns
    -------
    int
        The number of attachments skipped due to already existing on disk.

    Notes
    -----
    If the file already exists at the specified path, the function will skip downloading the file.
    """
    skipped_attachments = 0
    for attachment in submission["_attachments"]:
        if "download_url" in attachment:
            file_name = attachment["filename"]
            save_path = (
                Path(attachment_root)
                / db_table_name
                / "attachments"
                / Path(file_name).name
            )
            if save_path.exists():
                logger.debug(f"File already exists, skipping download: {save_path}")
                skipped_attachments += 1
                continue

            response = requests.get(attachment["download_url"], headers=headers)
            if response.status_code == 200:
                save_path.parent.mkdir(parents=True, exist_ok=True)
                with open(save_path, "wb") as file:
                    file.write(response.content)
                logger.debug(f"Download completed: {attachment['download_url']}")
            else:
                logger.error(
                    f"Failed downloading attachment: {attachment['download_url']}"
                )
    return skipped_attachments


def download_form_responses_and_attachments(
    headers, form_metadata, db_table_name, attachment_root
):
    """Download form responses and attachments from the KoboToolbox API.

    Parameters
    ----------
    headers : dict
        HTTP headers required for authentication and content type.
    form_metadata : dict
        Metadata of the form, including the data URI and translations.
    db_table_name : str
        The name of the database table where the form responses will be stored.
    attachment_root : str
        The root directory where attachments will be saved.

    Returns
    -------
    tuple
        A tuple containing:
        - list: Raw form submissions downloaded from the KoboToolbox API
        - int: Number of attachments skipped due to already existing on disk
        - str: Form name from metadata
        - str: Comma-separated form languages (or None if single language)
    """
    # Extract the data URI, form name, and translations from the metadata
    data_uri = form_metadata["data"]
    form_name = form_metadata.get("name")
    languages = form_metadata.get("content", {}).get("translations", [])
    form_languages = ",".join(filter(None, languages)) if languages != [None] else None

    # Download form responses with pagination from Kobo
    # (we do not paginate the INSERT, but instead accumulate all
    # submissions in memory here)
    # As of January 2026, the maximum page size is 1000 records
    # See: https://community.kobotoolbox.org/t/important-changes-to-api-v2-assets-uid-asset-data-result-limits/74610/8
    #
    # Note: We do not specify a ?sort= parameter here, matching Kobo's example implementation
    # linked above. This assumes the API provides a stable default sort order to ensure
    # consistent pagination.
    form_submissions = []
    skipped_attachments = 0
    limit = 1000
    start = 0

    while True:
        params = {"limit": limit, "start": start}
        form_data_response = requests.get(data_uri, headers=headers, params=params)
        form_data_response.raise_for_status()

        data = form_data_response.json()
        page_results = data["results"]
        form_submissions.extend(page_results)

        logger.info(
            f"[Form {form_name}] Fetched {len(page_results)} records (start={start}, total so far: {len(form_submissions)})"
        )

        # Download attachments for each submission in this page, if they exist
        for submission in page_results:
            if "_attachments" in submission:
                skipped_attachments += _download_submission_attachments(
                    submission, db_table_name, attachment_root, headers
                )

        # Check if there are more pages
        if not data.get("next"):
            break

        start += limit

    if skipped_attachments > 0:
        logger.info(f"Skipped downloading {skipped_attachments} media attachment(s).")

    logger.info(
        f"[Form {form_name}] Downloaded {len(form_submissions)} submission(s) total."
    )
    return form_submissions, form_name, form_languages


# TODO - YAGNI: Extract to f/common_logic/submission_flatten.py if/when ODK
# flattening is required; not worth a common module until then.
def _get_flattenable_kobo_rows(value):
    """Return a Kobo field value as a list of rows to flatten, or ``None`` to leave it alone.

    We only flatten values that look like a group of fields with slash-separated
    keys. There are two such shapes:

    A list of row dicts (repeat group / matrix), e.g.::

        [
            {"household_members/name": "Ada", ...},
            {"household_members/name": "Bo",  ...},
        ]

    A single dict of slash keys (field-list group), e.g.::

        {"location/lat": 1.0, "location/lng": 2.0}

    Both are returned as a list of rows. Everything else (scalars, empty
    containers, geolocation, attachments, and system lists/dicts like ``_tags``
    or ``_validation_status``) returns ``None`` and is kept as-is.
    """
    # Every row must be a dict with at least one slash key. This excludes plain
    # lists such as _tags, _attachments metadata, and empty repeats.
    if (
        isinstance(value, list)
        and value
        and all(isinstance(item, dict) for item in value)
        and all(any(isinstance(k, str) and "/" in k for k in item) for item in value)
    ):
        return value

    # A lone group dict has no repeat index, so wrap it as one row and let the
    # same flatten loop handle it. Requiring "/" on every key excludes system
    # dicts such as _validation_status.
    if (
        isinstance(value, dict)
        and value
        and all(isinstance(k, str) and "/" in k for k in value)
    ):
        return [value]

    return None


def flatten_kobotoolbox_submission(submission):
    """Flatten Kobo repeat-group and field-list payloads into wide slash-separated keys.

    Repeat groups and matrix questions arrive as ``list[dict]`` values with long
    slash-separated keys. Field-list groups may arrive as a lone ``dict`` with
    slash keys. Both are expanded to ``{group}/{index}/{leaf_key}`` (1-based index).

    Repeat groups can be nested (a repeat inside a repeat), so flattening recurses
    until no slash-keyed rows remain, e.g. ``{outer}/{i}/{inner}/{j}/{leaf_key}``.

    Parameters
    ----------
    submission : dict
        A single KoboToolbox submission record.

    Returns
    -------
    dict
        A flattened copy of the submission with repeat/field-list blobs expanded.
    """
    flat = {}
    for key, value in submission.items():
        rows = _get_flattenable_kobo_rows(value)
        if rows is None:
            flat[key] = value
        else:
            _flatten_kobo_rows(key, rows, flat)
    return flat


def _flatten_kobo_rows(prefix, rows, flat):
    """Expand ``rows`` under ``prefix`` into ``flat``, recursing into nested repeats."""
    for index, row in enumerate(rows, start=1):
        for slash_key, value in row.items():
            key = f"{prefix}/{index}/{slash_key.rsplit('/', 1)[-1]}"
            nested = _get_flattenable_kobo_rows(value)
            if nested is None:
                flat[key] = value
            else:
                _flatten_kobo_rows(key, nested, flat)


def transform_kobotoolbox_form_data(form_data, form_name=None, form_languages=None):
    """Transform KoboToolbox form data by adding metadata fields and formatting geometry for SQL database insertion.

    Parameters
    ----------
    form_data : list
        A list of form submissions downloaded from the KoboToolbox API.
    form_name : str, optional
        The name of the form from metadata. If provided, adds 'dataset_name' field to each submission.
    form_languages : str, optional
        Comma-separated list of form languages. If provided, adds 'form_translations' field to each submission.

    Returns
    -------
    list
        A list of transformed form submissions with added metadata fields and formatted geometry.
    """
    for i, submission in enumerate(form_data):
        submission = flatten_kobotoolbox_submission(submission)
        form_data[i] = submission
        # Add metadata fields if provided
        if form_name:
            submission["dataset_name"] = form_name
        submission["data_source"] = "KoboToolbox"
        if form_languages:
            submission["form_translations"] = form_languages

        # Transform geometry fields for GeoJSON compliance
        if "_geolocation" in submission:
            value = submission.pop("_geolocation")
            coordinates = None

            # Handle different input formats:
            # - From CSV: _geolocation is a string like "[36.97012, -122.0109429]"
            # - From server API: _geolocation is already a list like [36.97012, -122.0109429]
            if isinstance(value, str):
                value = value.strip()
                # Skip empty strings or invalid values
                if value and value not in ("[]", '""'):
                    try:
                        # Parse string representation of list to actual list
                        coords = ast.literal_eval(value)
                        # Only set coordinates if we have a valid 2-element list with numeric values
                        # This prevents issues with [None, None] or other invalid coordinate data
                        if (
                            isinstance(coords, list)
                            and len(coords) == 2
                            and all(
                                coord is not None and isinstance(coord, (int, float))
                                for coord in coords
                            )
                        ):
                            coordinates = coords
                    except Exception:
                        # Skip invalid coordinate strings that can't be parsed
                        pass
            # Same conditional setting of coordinates as above, but for the case where value is already a list
            elif (
                isinstance(value, list)
                and len(value) == 2
                and all(
                    coord is not None and isinstance(coord, (int, float))
                    for coord in value
                )
            ):
                coordinates = value

            # Convert [lat, lon] to [lon, lat] for GeoJSON compliance and add geometry fields
            if coordinates:
                coordinates = [float(coordinates[1]), float(coordinates[0])]
                submission.update({"g__type": "Point", "g__coordinates": coordinates})

    return form_data
