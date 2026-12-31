import csv
import json
import logging
from io import StringIO
from pathlib import Path

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def get_safe_file_path(storage_path: str, db_table_name: str, file_type: str):
    """
    Construct a safe file path for storing data, ensuring it remains within the specified storage directory;
    otherwise, raises a ValueError.
    """
    storage_path = Path(storage_path).resolve()
    file_path = (storage_path / f"{db_table_name}.{file_type}").resolve()

    if not file_path.is_relative_to(storage_path):
        raise ValueError("Invalid path: possible path traversal detected.")

    return file_path


def parse_csv_rows(text: str) -> list[list[str]]:
    """Parse CSV text using comma, semicolon (KoboToolbox), or tab delimiters.

    Parameters
    ----------
    text : str
        Decoded CSV contents.

    Returns
    -------
    list[list[str]]
        Rows including the header, without column or row-width validation.
        Empty input returns an empty list.
    """
    delimiters = ",;\t"
    try:
        dialect = csv.Sniffer().sniff(text[:65536], delimiters=delimiters)
    except csv.Error:
        # Sniffing can fail on inconsistent row widths. Parse the header with
        # each candidate so quoted delimiters do not influence the fallback.
        delimiter = max(
            delimiters,
            key=lambda candidate: len(
                next(csv.reader(StringIO(text, newline=""), delimiter=candidate), [])
            ),
        )
        return list(csv.reader(StringIO(text, newline=""), delimiter=delimiter))
    return list(csv.reader(StringIO(text, newline=""), dialect=dialect))


def _serialize_csv_cell(value):
    """Serialize a Python value for a CSV cell.

    Lists and dicts are JSON-encoded so they round-trip with how
    ``StructuredDBWriter`` persists complex values to TEXT columns. ``None``
    becomes an empty string (which downstream readers like
    ``csv_to_postgres.transform_csv_data`` translate back to ``None``).
    Other values are written as-is.
    """
    if value is None:
        return ""
    if isinstance(value, (list, dict)):
        return json.dumps(value)
    return value


def save_data_to_file(
    data,
    filename: str,
    storage_path: str,
    file_type: str = "json",
    *,
    allow_empty_geojson: bool = False,
):
    """
    Saves the provided data to a file in the specified format and storage path.

    Parameters
    ----------
    data : list or dict
        The data to be saved. For CSV, may be either a list of rows (each row a
        list of cells, with the first row being the header) or a list of dicts
        (header is the union of keys with ``_id`` first when present).
    filename : str
        The name of the file to save the data to, without extension.
    storage_path : str
        The directory path where the file will be saved.
    file_type : str
        The format to save the file as: "json", "geojson", or "csv".
    allow_empty_geojson : bool
        Whether to write a GeoJSON collection with an empty features list.
    """
    storage_path = Path(storage_path)
    storage_path.mkdir(parents=True, exist_ok=True)

    if not data or (
        file_type == "geojson"
        and isinstance(data, dict)
        and not data.get("features")
        and not (allow_empty_geojson and data.get("features") == [])
    ):
        logger.warning(f"No data to save for file: {filename}.{file_type}")
        return

    file_path = get_safe_file_path(storage_path, filename, file_type)

    if file_type in {"geojson", "json"}:
        with file_path.open("w") as f:
            json.dump(data, f)
    elif file_type == "csv":
        with file_path.open("w", newline="") as f:
            if isinstance(data[0], dict):
                other_keys = sorted({k for row in data for k in row if k != "_id"})
                has_id = any("_id" in row for row in data)
                fieldnames = (["_id"] + other_keys) if has_id else other_keys
                writer = csv.DictWriter(
                    f, fieldnames=fieldnames, quoting=csv.QUOTE_NONNUMERIC
                )
                writer.writeheader()
                for row in data:
                    writer.writerow(
                        {k: _serialize_csv_cell(row.get(k)) for k in fieldnames}
                    )
            else:
                writer = csv.writer(f, quoting=csv.QUOTE_NONNUMERIC)
                writer.writerows(data)
    else:
        raise ValueError(f"Unsupported file type: {file_type}")

    logger.info(f"{file_type.upper()} file saved to {file_path}")
