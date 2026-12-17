# Common logic

This directory contains common logic that is shared between connector scripts.

For more information on sharing common logic in Windmill, see https://www.windmill.dev/docs/advanced/sharing_common_logic

## SQL ingestion

Connectors use `StructuredDBWriter` for dynamic schemas and `_id` upserts.
The [Dataset Importer](../apps/gc_dataset_importer_v2.raw_app/README.md)
stages Create, Append, Merge and Sync operations in `dataset_importer_v2.py`.

Both paths use `identifier_utils.py` for column normalization and collisions.
In `db_operations.py`, use `fetch_table_columns` for schema inspection and
`fetch_column_mappings` and `insert_column_mapping` for persisted `__columns`
mappings. These helpers use the caller's cursor and leave transaction and
conflict handling to the caller. The importer locks mappings and commits schema,
mapping and row changes together.

[Issue #311](https://github.com/ConservationMetrics/gc-scripts-hub/issues/311)
tracks connector strategy decisions and further consolidation.
