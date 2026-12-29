# GeoJSON: Filter by Boundary and Notify

This flow connects two scripts:

1. [GeoJSON: Filter by Boundary](../../connectors/geojson/README.md#filter_geojson-keep-the-features-within-a-boundary)
2. [Twilio: Notify of new dataset records](../../connectors/twilio/README.md#twilio_dataset_update-notify-of-new-dataset-records)

Use it when a GeoJSON file covers a much larger area than you care about. For example, a partner pulls nation-wide government data into the datalake but only wants to know about features within their territory. The filter step writes the features that fall within the boundary to a dataset. The notify step then sends a WhatsApp message when any of them are new:

```
NOTIFICATION:

2 new features were detected within an area of interest of [[-61.8, 17.3], [-61.5, 17.6]] and written to *gov_parcels*. View them here: https://explorer.springfield.guardianconnector.net/map/gov_parcels

[Sent by Conservation Metrics, Inc.]
```

The header and footer come from the Twilio template and are always in English. The coordinates are the bounding box of the boundary, `[[west, south], [east, north]]`.

With `language` set to `Português`, the sentence reads:

```
2 feições novas foram detectadas dentro de uma área de interesse de [[-61.8, 17.3], [-61.5, 17.6]] e escritas em *gov_parcels*. Veja-as aqui: https://explorer.springfield.guardianconnector.net/map/gov_parcels
```

## When a message is sent

- A message is sent when features within the boundary are written to the dataset for the first time. See [New features](../../connectors/geojson/README.md#new-features) for how features are matched across runs.
- No message is sent when there are none. Running the flow again on the same file sends nothing.
- This flow does not fetch the GeoJSON file. Schedule it after whatever writes `input_geojson` to the datalake, such as an [ArcGIS download](../../connectors/arcgis/README.md).

## Inputs

**`input_geojson`** and **`filter_geojson`** are paths relative to `attachment_root`: the data to filter, and the boundary to filter it by.

**`db`** and **`db_table_name`** are the warehouse and the dataset that the features within the boundary are written to. Use a dataset only this flow writes to, so that "new" means new within the boundary.

**`language`** sets the language of the message. See the [Twilio README](../../connectors/twilio/README.md#twilio_dataset_update-notify-of-new-dataset-records) for the languages available.

**`instance_slug`** is passed to the Twilio script. Without it, the message has no map link.

**`twilio_message_template`** is a Twilio resource for the dataset update content template, whose only variable is `{{1}}`. It must not be the template used for change detection alerts.
