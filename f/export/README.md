# Export

A set of scripts for exporting data from a data warehouse into a variety of different formats.

## Edit existing records in a CSV

In Windmill, run **Export: Postgres to CSV** with **Editable** enabled.
Download `<table>.editable.csv` from the selected storage directory. In Dataset
Importer V2, choose the editable CSV option and select the same dataset.

- Keep `_gc_id` unchanged. It identifies the warehouse row. A field such as
  `source_id` holds ordinary data.
- Keep the stored column names. You can omit rows or columns you want to leave
  unchanged, except for the required `_gc_id` column.
- Use UTF-8 and commas. An unquoted blank cell represents SQL NULL, while
  `""` represents an empty string. Configure spreadsheets to preserve text,
  including leading zeros in IDs. Check the preview before applying changes.

Editable export supports tables with a text primary key named `_id` and up to
150 text columns in total. Dataset Importer V2 accepts files up to 25 MiB.
A stored column already named `_gc_id` makes the export ambiguous. Leave **Editable** off for the original
`<table>.csv` with its warehouse `_id` header. The bulk download ZIP continues
to use that original format.
