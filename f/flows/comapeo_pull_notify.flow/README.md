# CoMapeo: Fetch Observations and Notify

This flow connects two scripts:

1. [CoMapeo: Fetch Observations, Tracks, and Categories](../../connectors/comapeo/README.md)
2. [Twilio: Notify of new dataset records](../../connectors/twilio/README.md#twilio_dataset_update-notify-of-new-dataset-records)

The fetch step writes all CoMapeo projects to the warehouse, as the script does when it runs on its own. The notify step then sends a WhatsApp message about one project, named in `comapeo_project_name`, when new observations were written for it:

```
NOTIFICATION:

3 new observations were written to *comapeo_my_mapeo_project_observations*. Categories: Camp, Water Source. View them here: https://explorer.springfield.guardianconnector.net/map/comapeo_my_mapeo_project_observations

[Sent by Conservation Metrics, Inc.]
```

The header and footer come from the Twilio template and are always in English. The examples below show only the sentence the flow fills in.

With `category` set to `Camp`:

```
1 new observation was written to *comapeo_my_mapeo_project_observations*. Category: Camp. View it here: https://explorer.springfield.guardianconnector.net/map/comapeo_my_mapeo_project_observations
```

With `language` set to `Español`:

```
3 observaciones nuevas fueron escritas en *comapeo_my_mapeo_project_observations*. Categorías: Camp, Water Source. Consúltalas aquí: https://explorer.springfield.guardianconnector.net/map/comapeo_my_mapeo_project_observations
```

An observation is new the first time it is written to the warehouse. Observations fetched again on later runs, including edited ones, do not trigger a message. See [Returned values](../../connectors/comapeo/README.md) for how new observations are counted.

## When a message is sent

- A message is sent when the project has new observations, or new observations in `category` if it is set.
- No message is sent when there are none. The notify step is skipped when the CoMapeo server has no projects.
- The flow fails if `comapeo_project_name` does not match a fetched project. The error lists the projects that were fetched.
- **Missing attachments do not stop the flow.** Attachments often reach the CoMapeo archive server after their observations, so some may fail to download. Unlike a scheduled run of the script, the fetch step here sets `fail_on_missing_attachments` to `false`, so it succeeds and people are notified of the new observations right away. The fetch result reports `attachments_failed` per project. Missing attachments are downloaded on a later run once the server has them. Because the run succeeds, a missing attachment shows up only in that count and in the `*_missing_attachments.geojson` file, not as a failed run.

## Inputs

The fetch inputs (`comapeo`, `comapeo_project_blocklist`, `db`, `db_table_prefix`, `attachment_root`) are passed to the [CoMapeo script](../../connectors/comapeo/README.md) as they are.

**`comapeo_project_name`** is the project to send messages about, as its name is shown in CoMapeo. To be notified about more than one project, set up one flow per project.

**`category`** is optional, such as `Threat`. When set, a message is sent only when new observations in that category were written, and it counts only those. It is matched ignoring case. Observations without a category never match.

**`language`** sets the language of the message, including the words "observations" and "categories". See the [Twilio README](../../connectors/twilio/README.md#twilio_dataset_update-notify-of-new-dataset-records) for the languages available. Category names are shown as they are named in the CoMapeo project.

**`instance_slug`** is passed to the Twilio script. Without it, the message has no map link.

**`twilio_message_template`** is a Twilio resource for the dataset update content template, whose only variable is `{{1}}`. It must not be the template used for change detection alerts. See the [Twilio README](../../connectors/twilio/README.md#twilio_dataset_update-notify-of-new-dataset-records).
