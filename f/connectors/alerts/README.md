# `alerts_gcs`: Google Cloud Alerts Change Detection Integration

This script fetches change detection alerts and images from a storage bucket on Google Cloud Platform. The script transforms the data for SQL compatibility and stores it in a PostgreSQL database. Additionally, it saves before-and-after images -- as TIF and JPEG -- to a specified directory.

**Dataset** is `use_existing_dataset` or `create_new_dataset` (default). The form shows these as "Use existing dataset" and "Enter dataset name". Entering a name creates the dataset if needed and updates it if it already exists. Existing datasets are chosen from the public tables on `db`. A new dataset name is at most 53 characters so `{name}__metadata` still fits.

> [!NOTE]
>
> This script does not support GeoJSON files containing GeometryCollection geometries and will fail if any are detected.

## GCP API Queries

Change Detection alerts can be stored in a Google Cloud storage bucket.

Google Cloud storage has a built-in API solution, [GCS JSON API](https://cloud.google.com/storage/docs/json_api). To access this API regularly, we can use a Google Cloud account service.json key and the `google-cloud-storage` Python library.

## File storage and retrieval

### Google Cloud Platform

Change detection alert files are currently stored on GCP in this format:

**Vector:**

    <territory_id>/vector/<year_detec>/<month_detec>/alert_<id>.geojson

**Raster:**

    <territory_id>/raster/<year_detec>/<month_detec>/<sat_detec_prefix>_T0_<id>.tif
    <territory_id>/raster/<year_detec>/<month_detec>/<sat_detec_prefix>_T1_<id>.tif
    <territory_id>/raster/<year_detec>/<month_detec>/<sat_viz_prefix>_T0_<id>.tif
    <territory_id>/raster/<year_detec>/<month_detec>/<sat_viz_prefix>_T1_<id>.tif

**Tier 3 alerts:** All of a month's tier 3 (preliminary) alerts come in a single GeoJSON file in the same `vector` directory as that month's alerts. Its name contains `tier3`, e.g. `<territory_name>_tier3_<year>_<month>.geojson` or `alert_<year><month>_tier3_<territory_id>.geojson`. See [Tier 3 alerts](#tier-3-alerts).

**Retroactive alerts:** Alerts from earlier months that the provider circulates later have `RT_` before the alert ID in their filenames, e.g. `RT_<id>.geojson` and `<sat_viz_prefix>_T1_RT_<id>.tif`. See [Retroactive alerts](#retroactive-alerts).

**Metadata:** A single `alerts_tier_history.csv` file at the root of the bucket holds monthly alert counts for all territories. See [Metadata](#metadata).

### Warehouse

**Vector:**

    <territory_id>/<year_detec>/<month_detec>/<alert_id>/alert_<id>.geojson

The tier 3 GeoJSON goes directly in the month directory, alongside the alert directories:

    <territory_id>/<year_detec>/<month_detec>/<tier3 filename>.geojson

**Raster:**
Currently, we are assuming there to be only four raster images for each change detection alert: a 'before' and 'after' used for detection and visualization, respectively. Each of these is saved in both TIFF and JPEG format in the following way:

    <territory_id>/<year_detec>/<month_detec>/<alert_id>/images/<sat_viz_prefix>_T0_<id>.tif
    <territory_id>/<year_detec>/<month_detec>/<alert_id>/images/<sat_viz_prefix>_T0_<id>.jpg
    ...

A retroactive alert's directory keeps the `RT_` prefix, and its files keep their names:

    <territory_id>/<year_detec>/<month_detec>/RT_<id>/RT_<id>.geojson
    <territory_id>/<year_detec>/<month_detec>/RT_<id>/images/<sat_viz_prefix>_T0_RT_<id>.tif

WhatsApp notification after new alerts are written is handled by [`twilio_change_detection`](../twilio/README.md). The [Alerts: Download, Post, and Notify](../../flows/alerts_download_post_notify.flow/README.md) flow runs that script after this one.

## Confidence and Tier Validation

Confidence and tier validation are used by the alerts provider to determine the quality of the alert.

As of November 2026, `confidence` (a `0` or `1` value) is **deprecated** and will not be included for alerts beyond this date. Tiers replace it, so each alert (or metadata row) has either a `confidence` or a tier, not both. Alerts from before November 2026 keep their `confidence` and have no tier.

The tier is a value between 1 and 4 that represents the quality of the alert. It is called `tier_validation` in the alert GeoJSON properties and `tier` in the metadata CSV. The provider sends it as a string, and tier 3 can come as `3A` or `3B`.

#### Tier 1 — Field Validation

Confirmed by local inspection, airborne/drone survey, or ground enforcement action

#### Tier 2 — Confirmed Alert

AI alerts with probability > 40% validated by an image interpretation expert using satellite.

#### Tier 3 — Preliminary Alert

AI probability > 40% pending review (can be subdivided into 3A/3B by probability to prioritize the analyst queue).

> [!NOTE]
>
> We strip the trailing letter A or B from the tier_validation value of `3`, as the distinction is not useful for the user.

#### Tier 4 — Discard / Low Confidence

AI probability <40%, or flagged as False Positive during expert review.

### Tier 3 alerts

Tier 3 alerts are preliminary and not yet reviewed, so for now we keep them out of the database:

- **GeoJSON:** the monthly tier 3 file (any filename containing `tier3`) is downloaded to the warehouse but **not** written to the alerts table.
- **Images:** tier 3 rasters (any filename containing `tier3`) are not downloaded at all.
- **Metadata:** rows with a tier of `3`, `3A` or `3B` are dropped from the metadata table and are not used to compute alert statistics (the latest month, total alerts, and alert descriptions).

## Retroactive alerts

The alerts provider sometimes circulates alerts from earlier months after the fact. These retroactive alerts have `RT_` before the alert ID in every filename (GeoJSON and rasters), and they are stored under the month they belong to, not the month they were circulated.

- **Storage:** they are downloaded, converted, and written to the alerts table like any other alert. Their warehouse directory is `RT_<id>` rather than `<id>`.
- **Statistics and notifications:** they are **not** counted in the alerts statistics, and writing them alone does not make the script return a result. The result, and the WhatsApp message sent from it by the [Alerts: Download, Post, and Notify](../../flows/alerts_download_post_notify.flow/README.md) flow, only report alerts for the latest month.

> [!IMPORTANT]
>
> `max_months_lookback` filters files by the year and month directory they are in. With `max_months_lookback` set to `1`, retroactive alerts for any earlier month are never downloaded.
>
> When the provider validates a month, it also sends retroactive alerts for the three months before it. For example, when it validates December it also covers September, October and November. The script runs in the month after the one being validated (December's alerts arrive in January), so it has to reach back four months, to September. That is why `max_months_lookback` defaults to `4`, in this script and in the [Alerts: Download, Post, and Notify](../../flows/alerts_download_post_notify.flow/README.md) flow. If the provider changes how far back its retroactive alerts go, change `max_months_lookback` to match.

## Metadata

Each row of `alerts_tier_history.csv` gives an alert count for a territory, alert type, and month, with these columns:

    territory_id,type_alert,month,year,total_alerts,description_alerts,confidence,tier

Rows for the territory are written to the `<dataset>__metadata` table. Each row's `_id` is a hash of `territory_id`, `month`, `year`, `description_alerts`, and `confidence`, plus `tier` if the row has one. Rows without a tier (imported before tiers existed) are hashed without the `tier` column, so they keep the same `_id` they had before and are not duplicated when re-synced.
