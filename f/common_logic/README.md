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

Scripts Hub exports expose the primary key as `_gc_id`. This field is reserved.
On existing datasets, V2 interprets other exported fields as stored names.
Merge and Sync can match by `_gc_id` through the existing identity selector.
Every selected combination containing it must already exist. When matching
by other fields, the exported key is ignored. Inserted rows always receive
new keys, including on Create and Append.
