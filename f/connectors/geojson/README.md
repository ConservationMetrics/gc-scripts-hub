# `geojson_to_postgres`: Import a GeoJSON file into a PostgreSQL table

This script reads a GeoJSON file and inserts its contents into a PostgreSQL table, flattening all data into TEXT columns.

### Behavior
 
* Each feature's `geometry` object is decomposed into separate TEXT columns, prefixed with `g__`.
  
  Example: `geometry.type` → `g__type`, `geometry.coordinates` → `g__coordinates`

* Each properties field is inserted as-is into a column matching the property name.
  
  Example: `properties.category` → `category`

* The feature's top-level `id` (if present) is used as the primary key `_id`.

### Parameters

**Dataset** is `use_existing_dataset` or `create_new_dataset` (default when the script is run from its form). The form shows these as "Use existing dataset" and "Enter dataset name". Entering a name creates the dataset if needed and updates it if it already exists. A typed name is at most 54 characters. Other scripts that call this one can keep passing a table name and omit `destination_action`.

### Notes
* The data is inserted as flat text fields — no geometry types or JSONB columns are used.
* PostGIS is _not_ used at this stage. This approach may change based on requirements downstream.
* Optionally, the input file is deleted after import.
* Currently, this script does not handle GeometryCollection geometries. It will write the GeoJSON to the database, but the `g__coordinates` column will be empty.
# `filter_geojson`: Keep the features within a boundary

This script reads a GeoJSON FeatureCollection, such as national government data, and keeps the features that fall within a boundary GeoJSON, such as a territory. It writes those features to a dataset and reports how many of them are new. The [GeoJSON: Filter by Boundary and Notify](../../flows/geojson_filter_notify.flow/README.md) flow runs it, then sends a WhatsApp message about the new features.

### Behavior

* A feature is kept when its geometry intersects the boundary, so points on the edge, and lines and polygons that cross it, are kept.
* The boundary may be a FeatureCollection, a Feature, or a bare geometry. When it holds several polygons, a feature that intersects any of them is kept. Invalid polygons, such as self-intersecting ones, are repaired first. A boundary with no polygon area is an error.
* Features without a geometry are skipped and counted.
* Kept features are written as [`geojson_to_postgres`](#geojson_to_postgres-import-a-geojson-file-into-a-postgresql-table) writes them. Nothing is written when no features are within the boundary.
* Both files are expected in WGS 84 longitude and latitude, as [RFC 7946](https://datatracker.ietf.org/doc/html/rfc7946#section-4) requires. No reprojection is done.

### New features

A feature is new the first time it is written to the dataset. Running the script again on the same file finds no new features, so a scheduled flow only notifies about features it has not seen before.

Features are matched across runs by their top-level `id`. A feature without an `id` gets one from a hash of its geometry and properties. For such a feature, any change to its geometry or properties makes it a new feature, and its previous row stays in the dataset.

Rows are never removed. A feature that is later deleted from the source, or moved outside the boundary, keeps its row.

### Parameters

**`input_geojson`** and **`filter_geojson`** are paths relative to **`attachment_root`** (by default the datalake). **`db_table_name`** is the dataset to write to; it is created if needed.

### Returned values

```json
{
  "db_table_name": "gov_parcels",
  "features_total": 1200,
  "features_within_boundary": 14,
  "features_without_geometry": 0,
  "new_features": 2,
  "boundary_bbox": [[-61.8, 17.3], [-61.5, 17.6]]
}
```

* `features_within_boundary` counts every kept feature, new or not. Features that share an `id` are written once, so they count once.
* `new_features` counts the kept features that were not yet in the dataset.
* `boundary_bbox` is the boundary's bounding box, `[[west, south], [east, north]]`, rounded to 4 decimals. The flow shows it in the message.
