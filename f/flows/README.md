# Flows

This directory contains Windmill flows that coordinate work across connectors and other scripts. A flow here carries out an operational workflow: it calls existing capabilities and decides what happens next.

[`alerts_download_post_notify`](alerts_download_post_notify.flow/README.md) is one example. It fetches change-detection alerts, posts them to CoMapeo, and notifies recipients through Twilio. [`comapeo_pull_notify`](comapeo_pull_notify.flow/README.md) belongs here for the same reason. It fetches CoMapeo observations and sends a Twilio message when new ones arrive, optionally only for one category, such as threats. [`geojson_filter_notify`](geojson_filter_notify.flow/README.md) writes the features of a GeoJSON file that fall within a boundary, such as a territory, and sends a Twilio message when new ones arrive.

A flow that implements one service's capability stays in [`connectors/`](../connectors/README.md), next to the scripts that support it. [`gbif_download`](../connectors/gbif/README.md) submits a GBIF occurrence download, polls until the archive is ready, and imports it. Those steps are the connector's own mechanics. A caller asks for GBIF data and does not manage the asynchronous download itself.

Place a flow by what it implements:

| Location      | Responsibility                                                         |
| ------------- | ---------------------------------------------------------------------- |
| `connectors/` | A capability of one service, including any steps that service requires |
| `flows/`      | A workflow that uses those capabilities                                |

Whether Windmill represents the work as a script or a flow does not decide the directory.
