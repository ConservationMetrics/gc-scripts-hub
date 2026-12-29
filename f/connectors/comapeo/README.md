# `comapeo_pull`: Fetch Observations, Tracks, and Categories from CoMapeo API

This script fetches observations, tracks, and category definitions from the REST API of a [CoMapeo archive server](https://github.com/digidem/comapeo-core/tree/server/src/server), which stores data from multiple CoMapeo projects. Each project contains observation data, track data, and attachments.

**Observations and Tracks:** for each project, the observations and tracks data are stored in separate tables prefixed by `table_prefix` with `_observations` and `_tracks` suffixes. 

For example, with a `table_prefix` of "comapeo" and a `name` of "My Mapeo Project", this script will create Postgres tables named `comapeo_my_mapeo_project_observations` and `comapeo_my_mapeo_project_tracks`. 

**Deleting an observation or track.** When the CoMapeo archive server reports a row as deleted (aka, tombstoned), the connector removes the matching record from the warehouse table. If you undo the deletion in CoMapeo, the record appears in the warehouse again once the connector receives it.

The GeoJSON export written to the data lake still includes all features from the last non-empty response, including records marked as deleted.

The connector only removes a warehouse row when the server marks its `docId` as `deleted: true`. If a run fails partway through, changes already written to the warehouse remain in place.

**Attachments:** media attachment files (e.g. photos and audio) for observations will be stored in the following directory schema: `{attachment_root}/comapeo/{project_name}/attachments/...`. (Tracks do not have attachments, so no attachment downloading is performed for tracks.)

**Missing attachments:** attachments often reach the archive server after their observations, so some downloads can fail. The observations are still written. Each project's observations with a failed download are saved to `{attachment_root}/comapeo/{project_name}/{project_name}_observations_missing_attachments.geojson`. Attachments already on disk are skipped, so a failed attachment is tried again on every run until it downloads.

By default, the run then fails once all data has been written, so the problem shows up in scheduled runs. The error message includes the per-project summary described under **Returned values**. Set `fail_on_missing_attachments` to `false` to have the run succeed instead and return that summary, with the count in `attachments_failed`. The [CoMapeo: Fetch Observations and Notify](../../flows/comapeo_pull_notify.flow/README.md) flow does this so that people are notified of new observations right away.

**Presets and fields:** In CoMapeo, category definitions are stored as `presetRef`, and fields for each category are stored as `fieldRef`. The complete preset and field configurations are saved as `{attachment_root}/comapeo/{project_name}/presets.json` and `{attachment_root}/comapeo/{project_name}/fields.json`, respectively,for archiving and future interpretation by humans or large language models (see https://github.com/ConservationMetrics/gc-scripts-hub/issues/178 for more details). The script also extracts key fields from the presets (`name`, `terms`, `color`, and icon filename) to enrich observation and track data in the database, and adds a `category_icon` field to each observation that contains the icon filename (e.g., `"camp.png"`).

**Icons:** icons for each preset will be stored in the following directory schema: `{attachment_root}/comapeo/{project_name}/icons/...`

**Returned values:** the script returns a summary per project, so that a flow can act on what was written (e.g. send a notification):

```json
{
  "My Mapeo Project": {
    "observations_fetched": 3,
    "attachments_failed": 0,
    "db_table_name": "comapeo_my_mapeo_project_observations",
    "new_observations": 2,
    "new_observations_by_category": { "Camp": 1, "Water Source": 1 }
  }
}
```

`new_observations` counts observations written to the warehouse for the first time in this run. Observations already in the table are not counted, even if they were edited. An observation that was deleted and then restored is written again, so it counts as new. Observations without a category count toward `new_observations` but are left out of `new_observations_by_category`.

## Endpoints

The request header must include an access token in the format: 

    Authorized: Bearer <token>.

See the fixture data in the [server_responses.py](./tests/assets/server_responses.py) file for complete responses from the server for the endpoints below.

### `GET /projects`

```json
{
  "data": [
    {
      "projectId": "abc123",
      "name": "My Mapeo Project"
    }
  ]
}
```

### `GET /projects/abc123/observation`

```json
{
  "docId": "987xyz",
  ...
  "attachments": [
    { "url": "https://comapeo.example/projects/abc123/attachments/attachment1_hash/photo/blob1_hash" },
    { "url": "https://comapeo.example/projects/abc123/attachments/attachment2_hash/photo/blob2_hash" }
  ],
  "tags": {
    ...
  },
  "lat": -12,
  "lon": 34,
  "metadata": {
    ...
  }.
  "presetRef": {
    "docId": "preset_doc_id",
    "versionId": "version_id",
    "url": "https://comapeo.example/projects/abc123/preset/preset_doc_id"
  }
}
```

### `GET /projects/abc123/track`

```json
{
  "docId": "track_xyz",
  ...
  "locations": [
    {
      "timestamp": "2024-10-09T08:07:06.543Z",
      "mocked": false,
      "coords": {
        "latitude": -12,
        "longitude": 34
      }
    },
    ...
  ],
  "observationRefs": [],
  "tags": {},
  "presetRef": {
    "docId": "preset_doc_id",
    "versionId": "version_id",
    "url": "https://comapeo.example/projects/abc123/preset/preset_doc_id"
  }
}
```

Tracks are stored with LineString geometry (from the `locations` array coordinates) and a parallel `timestamps` array in the database. The timestamps array corresponds to each coordinate point in the LineString, with index 0 in both arrays aligning.

### `GET /projects/abc123/attachments/:attachmentHash/photo/:docId`

This endpoint retrieves the binary data of a specific attachment, such as a photo, associated with a project. The response will contain the raw binary content of the file, which can be saved or processed as needed.

### `GET /projects/abc123/preset`

```json
{
  "data": [
    {
      "docId": "preset_doc_id",
      "name": "My Preset",
      "terms": ["term1", "term2"],
      "iconRef": {
        "docId": "icon_doc_id",
        "url": "https://comapeo.example/projects/abc123/icon/icon_doc_id"
      },
      "color": "#000000",
      ...
    },
    ...
  ]
}
```

### `GET /projects/abc123/field`

```json
{
  "data": [
    {
      "docId": "preset_doc_id",
      ...
      "schemaName": "field",
      ...
      "tagKey": "plant-species",
      "type": "text",
      "label": "Plant species",
      "appearance": "multiline",
      ...
      "helperText": "What kind of plant?",
      ...
    },
    ...
  ]
}
```

This endpoint retrieves all presets for a project. Per the [CoMapeo schema documentation](https://github.com/digidem/comapeo-schema/blob/main/schema/preset/v1.json), presets define how map entities are displayed to the user. They define the category that is assigned to an observation, the icon used on the map, and the fields / questions shown to the user when they create or edit the entity on the map.

### `GET /projects/abc123/icon/:docId`

This endpoint retrieves the binary data of a specific icon file associated with a preset. The response will contain the raw binary content of the file (typically a PNG image).

# `comapeo_alerts`: Post Alerts to CoMapeo API

This script fetches alerts data from a database and posts it to a CoMapeo server. The alerts table is chosen from the public tables on `db`. Sidecar tables (`__columns`, `__labels`, `__metadata`) are omitted.

## Endpoints

The request header must include an access token in the format: 

    Authorized: Bearer <token>.

### `POST /projects/abc123/remoteDetectionAlerts`

```json
{
  "detectionDateStart": "2024-11-03T04:20:69Z",
  "detectionDateEnd": "2024-11-04T04:20:69Z",
  "sourceId": "abc123",
  "metadata": { "foo": "bar" },
  "geometry": {
    "type": "Point",
    "coordinates": [12, 34]
  }
}
# => HTTP 201, no response body
```

### `GET /projects/abc123/remoteDetectionAlerts`

```json
[
  {
    "detectionDateStart": "2024-11-03T04:20:69Z",
    "detectionDateEnd": "2024-11-04T04:20:69Z",
    "sourceId": "abc123",
    "metadata": { "foo": "bar" },
    "geometry": {
      "type": "Point",
      "coordinates": [12, 34]
    }
  },
  ...
]
```
