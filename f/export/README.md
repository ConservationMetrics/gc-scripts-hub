# Export

Run **Export: Postgres to CSV** or **Export: Postgres to GeoJSON** in Windmill.
Download `<table>.csv` or `<table>.geojson` from the selected storage directory.
The bulk PostgreSQL ZIP uses the same CSV format for each table.

Warehouse `_id` is exported as `_gc_id` in CSV and `properties._gc_id` in GeoJSON.
This replaces the previous CSV `_id` header and GeoJSON `Feature.id`.
Other fields keep their stored names. GeoJSON uses `g__type` and `g__coordinates`
for feature geometry. Tables containing both `_id` and `_gc_id` must resolve
the name collision before export.

## Edit records and merge them back

1. Keep the stored column names and `_gc_id` values unchanged. Preserve IDs as
   text when editing in a spreadsheet. Use UTF-8 and commas for CSV. An
   unquoted blank cell represents SQL NULL and `""` represents empty text.
2. In Dataset Importer V2, choose **Merge**, select the original dataset and
   upload the file. Select `_gc_id` as the identity and prefer imported values.
3. Review the preview before confirming. An unchanged file should show zero
   changes. Merge keeps records omitted from the file. Sync deletes them.

Source identifiers such as `source_id` are separate from warehouse keys.
Use upstream tools for changes to fields managed by a scheduled connector.
