import json
import uuid

import psycopg
import pytest
from psycopg import sql

from f.common_logic import ingest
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
        ("batch", 1),
        ("batch", 2),
        ("batch", 3),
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


@pytest.mark.parametrize("goal", ["create", "append", "merge", "sync"])
@pytest.mark.parametrize("policy", ["existing", "imported"])
def test_plan_and_apply_over_temporary_relation(mock_db_connection, goal, policy):
    batch = uuid.uuid4()
    relation = sql.Identifier("pg_temp", "batch_rows")
    rows = [{"code": "a", "note": None}, {"code": "b", "color": "green"}]
    mapping = _source_mapping(rows)
    with psycopg.connect(mock_db_connection) as conn, conn.cursor() as cursor:
        cursor.execute(
            "CREATE TEMP TABLE batch_rows (import_id uuid, row_ordinal int, payload jsonb)"
        )
        cursor.executemany(
            "INSERT INTO batch_rows VALUES (%s, %s, %s)",
            _payloads(batch, rows, mapping),
        )
        before = {}
        if goal != "create":
            cursor.execute(
                "CREATE TABLE observations (_id text primary key, code text, note text)"
            )
            cursor.execute(
                "INSERT INTO observations VALUES ('original','a','old'), ('other','c','manual')"
            )
            before = ingest._lock_target(cursor, "observations")
        plan = ingest._plan(
            cursor,
            relation,
            batch,
            "observations",
            goal,
            mapping,
            ["code"],
            policy,
            before,
        )
        ingest._prepare_target(
            cursor, "observations", goal, mapping, locked_columns=before
        )
        ingest._write_rows(cursor, relation, batch, "observations", goal, mapping, plan)
        cursor.execute("SELECT _id, note FROM observations")
        result = dict(cursor.fetchall())
        changes = goal in {"merge", "sync"} and policy == "imported"
        assert plan["updated"] == int(changes)
        assert plan["columns_added"] == (3 if goal == "create" else 1)
        assert plan["added"] == (1 if goal in {"merge", "sync"} else 2)
        assert plan["deleted"] == int(goal == "sync")
        assert plan["final_count"] == len(result)
        if goal != "create":
            assert result["original"] == (None if changes else "old")
            assert ("other" in result) == (goal != "sync")
