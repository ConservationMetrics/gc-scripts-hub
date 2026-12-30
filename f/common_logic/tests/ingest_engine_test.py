"""Exercise transaction and batch boundaries without any upload session."""

from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from f.common_logic import ingest


def test_engine_scopes_sync_to_one_batch_and_rolls_back_on_count_mismatch(
    mock_db_connection,
):
    with psycopg.connect(mock_db_connection) as conn, conn.cursor() as cursor:
        cursor.execute("CREATE TABLE birds (_id TEXT PRIMARY KEY, species TEXT)")
        cursor.execute("INSERT INTO birds VALUES ('a','ibis'), ('b','heron')")
        conn.commit()
        cursor.execute(
            "CREATE TEMP TABLE pending (import_id UUID, row_ordinal INT, payload JSONB)"
        )
        batch = ingest.Batch(sql.Identifier("pg_temp", "pending"), uuid4())
        unrelated = ingest.Batch(batch.table, uuid4())
        rows = [{"species": "ibis", "count": 1}, {"species": "eagle", "count": 2}]
        mapping = ingest.source_mapping(rows)
        ingest.stage_rows(cursor, unrelated, [{"species": "heron"}], mapping)
        ingest.stage_rows(cursor, batch, rows, mapping)
        ingest.lock_target(cursor, "birds")
        plan = ingest.plan_batch(
            cursor, batch, "birds", mapping, "sync", ["species"], "imported"
        )
        assert plan["source_count"] == plan["final_count"] == 2
        assert plan["added"] == plan["updated"] == plan["deleted"] == 1

        # A second writer cannot invalidate the plan while this transaction holds the lock.
        with (
            psycopg.connect(mock_db_connection) as other,
            pytest.raises(psycopg.errors.LockNotAvailable),
        ):
            other.execute("LOCK TABLE birds IN ROW EXCLUSIVE MODE NOWAIT")

        with (
            pytest.raises(ingest.ImportValidationError, match="deletion count"),
            conn.transaction(),
        ):
            ingest.apply_batch(
                cursor, batch, "birds", mapping, "sync", {**plan, "deleted": 0}
            )
        assert not ingest.public_relation_exists(cursor, "birds__columns")
        cursor.execute("SELECT * FROM birds ORDER BY _id")
        assert cursor.fetchall() == [("a", "ibis"), ("b", "heron")]

        ingest.apply_batch(cursor, batch, "birds", mapping, "sync", plan)
        cursor.execute("SELECT species, count FROM birds ORDER BY species")
        assert cursor.fetchall() == [("eagle", "2"), ("ibis", "1")]
        cursor.execute("SELECT _id FROM birds WHERE species = 'ibis'")
        assert cursor.fetchone() == ("a",)
