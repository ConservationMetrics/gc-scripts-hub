import json

import psycopg

from f.common_logic.ingest import (
    _json_value,
    _payloads,
    _serialize_float_values,
    _source_mapping,
)


def test_prepare_sparse_rows(mock_db_connection):
    rows = [
        {
            "_id": "11",
            "_gc_id": "external",
            "source_id": "question",
            "g__type": "Point",
            "g__coordinates": _json_value([1, 2]),
            "group/repeat": _json_value([{"x": 3}]),
            "number": 3.0,
        },
        {"number": None},
        {"_id": "12"},
    ]
    mapping = _source_mapping(rows)
    assert mapping["_id"] == "source_id"
    assert mapping["source_id"] not in {"_id", "source_id"}
    assert mapping["_gc_id"] == "_gc_id"
    with psycopg.connect(mock_db_connection) as conn, conn.cursor() as cursor:
        _serialize_float_values(cursor, rows)
    prepared = list(_payloads("batch", rows, mapping))
    assert [(batch, index) for batch, index, _ in prepared] == [
        ("batch", 1), ("batch", 2), ("batch", 3)
    ]
    assert [json.loads(payload) for _, _, payload in prepared] == [
        {
            "source_id": "11",
            "_gc_id": "external",
            mapping["source_id"]: "question",
            "g__type": "Point",
            "g__coordinates": "[1, 2]",
            "repeat__group": '[{"x": 3}]',
            "number": "3",
        },
        {"number": None},
        {"source_id": "12"},
    ]
