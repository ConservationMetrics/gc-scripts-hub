# Common logic

This directory contains common logic that is shared between connector scripts.

For more information on sharing common logic in Windmill, see https://www.windmill.dev/docs/advanced/sharing_common_logic

## SQL ingestion

Currently, `StructuredDBWriter` is the connector interface for dynamic 
schemas and `_id` upserts. Dataset Importer adds staged Create,
Append, Merge, and Sync workflows without changing that interface.

Both paths share the warehouse contracts in `identifier_utils.py` and
`db_operations.py` for ordered column normalization, persisted `__columns`
mappings, collision handling, and mapping-table names. Import workflows own
their transaction so schema, mapping, and row changes commit or roll back
together.

### Record identity

Every warehouse row has an immutable primary key, `_id`. V2 generates the key on
insert and preserves it on update. A source can supply its own `_id`, usually
stored as `source_id`. The `__columns` table records its actual destination,
including any suffix needed because a different field already owns that name.
A legacy `_id → _id` entry describes the old writer's convention. Ordinary
uploads never use that entry to assign or match a warehouse key.

- **Source Merge** resolves one to three original field names through that
  mapping. An external `_gc_id` is ordinary source data.
- **Editable CSV reimport** uses the export's `_gc_id` to match the existing
  warehouse key. Other headers name existing stored columns directly.
  Reimport changes supplied cells only. It cannot insert or delete records,
  change warehouse keys, create columns or modify source mappings.

Use the editable CSV from `f/export/postgres_to_file/postgres_to_csv` for this
workflow. Keep IDs unchanged and select the dataset the file came from.
A later connector run can replace edits to fields managed by that source.

### Scheduled Merge

Pass a nonempty list of dictionaries keyed by original field names. The
connector handles parsing and source validation. Skip empty fetches.

```python
from f.common_logic.ingest import ingest

result = ingest(
    db=db,
    table_name="observations",
    rows=[{"docId": "a1", "name": "Heron"}],
    identity_fields=["docId"],
    strategy="merge",
    update_policy="imported",
)
```

Choose one to three matching fields. Merge creates an absent table and
keeps all unmatched records. The imported policy replaces supplied cells
(including explicit nulls) and leaves omitted keys alone. The existing policy
only inserts new records. Warehouse keys remain immutable. The result includes
the source mapping and counts for added, updated and unchanged records,
new columns and final rows. DDL, mappings and row changes commit together or
roll back on error. Source files and other connector effects are separate.

When adopting an older writer that used a source field as the primary key,
pass that single identity as `legacy_key_field`. For example, an incoming
`_id` normally maps to `source_id`. Its historical `_id → _id` sidecar entry
remains as evidence alongside the new source mapping. Only exact incoming
keys under that verified convention can fill null source IDs. A returning
record can therefore recover its key later, while unrelated manual records
keep nulls. Backfill alone does not increment the updated count. Ordinary
interactive uploads never perform this recovery.

An optional `corroborating_field` names another stable, unique source field.
Populated conflicting values stop the transaction and never select a match.
The job also stops on ambiguous identities, conflicting mappings or an
incoming single-field identity already present in an unmapped candidate column. Check the
sidecar against the actual dataset before retrying. Interactive imports before mapping persistence
could omit the mapping for uploaded `_id`, so confirm its destination before
adding the missing mapping. Do not infer provenance from the key's shape.
