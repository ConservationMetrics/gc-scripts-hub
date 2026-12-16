# CoMapeo: Fetch Observations and Notify

This flow connects two scripts:

1. [CoMapeo: Fetch Observations, Tracks, and Categories](../../connectors/comapeo/README.md)
2. [Twilio: Notify of new dataset records](../../connectors/twilio/README.md#twilio_dataset_update-notify-of-new-dataset-records)

The fetch step writes all CoMapeo projects to the warehouse, as when the script runs on its own. The notify step then sends a WhatsApp message about the project named in `comapeo_project_name` when new observations were written for it:

```
3 new CoMapeo observations were written to *comapeo_my_mapeo_project_observations*. Categories: Camp, Water Source. View them here: https://explorer.springfield.guardianconnector.net/map/comapeo_my_mapeo_project_observations
```

Set `category` to send messages only about observations in that category. The message then counts only those observations.

No message is sent when there are no new observations, or none in `category`. The notify step is also skipped when the CoMapeo server has no projects. The flow fails if `comapeo_project_name` does not match a fetched project.

Attachments often reach the CoMapeo archive server after their observations, so some may fail to download. Unlike a scheduled run of the script, the fetch step in this flow does not fail when that happens. People are notified of the new observations right away, and `attachments_failed` in the fetch result shows how many attachments are missing. They are downloaded on a later run once the server has them.
