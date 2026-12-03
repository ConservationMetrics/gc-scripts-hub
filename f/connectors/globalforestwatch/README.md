# `gfw_alerts`: Download and Store Alerts from Global Nature Watch

> [!NOTE]
> Global Nature Watch was formerly known as Global Forest Watch (GFW). The script, directory, and API identifiers still use the `gfw` / `globalforestwatch` names.

This script can retrieve various types of alerts, such as GLAD and Integrated Forest Alerts, from the [Global Nature Watch Data API](https://data-api.globalforestwatch.org/), for a given bounding box. The alerts are then formatted as GeoJSON and stored in a PostgreSQL database. The script also saves the GeoJSON files to a specified directory for further use.

**Dataset** is `use_existing_dataset` or `create_new_dataset` (default). The form shows these as "Use existing dataset" and "Enter dataset name". Entering a name creates the dataset if needed and updates it if it already exists. Existing datasets are chosen from the public tables on `db`. A new dataset name is at most 54 characters and is also the datalake subdirectory.

The script uses a `max_months_lookback` parameter to specify how many months of historical data to fetch. For example, setting `max_months_lookback: 6` will fetch alerts from the last 6 months. The script automatically creates metadata records tracking the detection range for each day in the lookback period, ensuring accurate monitoring coverage information even when no alerts are found. Note that each alert source is updated daily on the GNW API, so we use the date that the script is run to determine the latest date of the detection range.

Currently, we support fetching the following alerts from GNW:

* [Integrated deforestation alerts](https://data.globalforestwatch.org/datasets/gfw::integrated-deforestation-alerts/about)
* [GLAD alerts](https://glad.umd.edu/dataset/glad-forest-alerts) - either Landsat or Sentinel-2
* [RADD alerts](https://data.globalforestwatch.org/datasets/gfw::deforestation-alerts-radd/about)
* [DIST-ALERT](https://doi.org/10.5067/SNWG/OPERA_L3_DIST-ALERT-HLS_V1.001) (`umd_glad_dist_alerts`): Vegetation disturbance alerts for all ecosystems (not just forests), at 30 m resolution and updated weekly. Confidence is `nominal` (2–3 consecutive detections) or `high` (4 or more). These are stored with `description_alerts` set to `disturbance` in the metadata table.
* [NASA VIIRS fire alerts](https://data.globalforestwatch.org/documents/gfw::viirs-active-fires/about)

You can use these scripts to download data from GNW for your own analytical purposes, or to visualize them in a tool like QGIS or [Guardian Connector Explorer](https://github.com/conservationmetrics/gc-explorer). 

> [!IMPORTANT]
> Please note that if you intend to use GC Explorer's Alert Dashboard view, which renders GeoJSON data constructed from a PostgreSQL table, your dataset should remain relatively small (**recommended: less than 2,500 alerts**). 
> 
> Datasets like deforestation alerts can be quite large depending on the area of interest and the time period, and may not be suitable for the Alert Dashboard view which is designed for smaller datasets. You may however want to visualize this data in a different tool, like Superset.

> [!NOTE]
> This script makes a query request to conduct on-the-fly data analysis. This means that for large areas, it may take a while for the GNW API to return the result. Additionally, there is a **maximum allowed payload size of 6291556 bytes**.
>
> If we ever need to work around this payload size limit, we can use a [batch download endpoint](https://data-api.globalforestwatch.org/#tag/Query/operation/query_dataset_list_post_dataset__dataset___version__query_batch_post). This endpoint will provide a job ID, and trigger the query in the background. Once complete, accessing the job ID via a ` /job/{job_id}` endpoint will return a download link.

To use this script, **you need a valid API key from the GNW Data API**: See [Getting a GNW API Key](#getting-a-gnw-api-key) below.

## Getting a GNW API Key

These are the steps for getting a Global Nature Watch Data API key.

### 1. Sign up for a Resource Watch API account

https://api.resourcewatch.org/

### 2. Get a JWT token

https://resource-watch.github.io/doc-api/quickstart.html#2-obtain-your-jwt-for-authentication

This token will not expire unless you change your user information.

### 3. Get the GNW API key

https://resource-watch.github.io/doc-api/quickstart.html#3-create-your-application-and-get-your-api-key

```bash
curl -X POST "https://data-api.globalforestwatch.org/auth/apikey" \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer <your-jwt-token>" \
  -d '{
    "alias": "test-key",
    "email": "your-email@domain.com",
    "organization": "Your Organization Name",
    "domains": []}'
```

> [!NOTE] 
> The API key expires after one year. You will need to retrieve a new key afterwards. In the future, we can look at doing this programmatically.

## Getting a Bounding Box

Your bounding box needs to be in a three-ring format:

```json
[[[-180, -90], [-180, 90], [180, 90], [180, -90], [-180, -90]]]
```

If you don't already have a bounding box, you can use the following tool to get one: https://boundingbox.klokantech.com/

Draw a box on the map, and then change the format (in the dropdown on the bottom left corner) to "GeoJSON" and copy the coordinates.

## 📚 Reference

* Available datasets from the GNW API Documentation: https://data-api.globalforestwatch.org/datasets