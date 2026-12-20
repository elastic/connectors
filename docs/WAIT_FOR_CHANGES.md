# Waiting for changes in the connector indices

The connector service polls `.elastic-connectors` and `.elastic-connectors-sync-jobs` every `service.idling` seconds. Between two polls it asks Elasticsearch to tell it when a connector or a sync job is written, and polls right away when one of them is a document it has to act on. A requested sync then starts within about a second, where it otherwise takes up to `service.idling` seconds. `service.idling` is 3 seconds unless it is set.

This needs the `POST _connector/_wait` endpoint in Elasticsearch. The service checks once whether Elasticsearch has it. Without the endpoint the service sleeps `service.idling` seconds between polls, as it always did.

## What it does

Between two polls a service holds one request open:

```
POST _connector/_wait
{
  "checkpoints": { "connectors": <last seen>, "sync_jobs": <last seen> },
  "connector_ids": [...],
  "service_types": [...],
  "job_types": [...],
  "timeout": "<time left>",
  "size": 100,
  "wait_for_match": true
}
```

Elasticsearch answers when a connector or sync job that matches the filters is written, or when the timeout passes. The answer holds the documents written since the checkpoints, with the fields the service needs to decide, and the new checkpoints. Elasticsearch answers once the index has refreshed past the write, which is up to a second later, so the answer never misses a document that was written before its checkpoints.

The service applies its own rule to the returned documents. If one matches, it runs its loop right away. If none does, it sends the next request with the new checkpoints. The polling interval stays the upper bound, so without writes the service behaves as before.

| Service | Asks for | Wakes up for |
|---|---|---|
| Job scheduling | its connectors | a connector with status `created` or `configured`, with edited sync rules, or whose `scheduling.streaming.enabled` or streams selected for streaming changed |
| Content sync job execution | its connectors and their `full`, `incremental` and `streaming` jobs | a `full` or `incremental` job that is not `in_progress` or `canceling`, and a `streaming` job that stopped |
| Access control sync job execution | its connectors and their `access_control` jobs | a job that is not `in_progress` or `canceling` |
| Streaming sync job execution | its connectors and their `streaming`, `full` and `incremental` jobs | a `streaming` job that is `pending` or `suspended`, or `canceling` without a worker, and a `full` or `incremental` job that ended |

The scheduler wakes up for the states it acts on right away: a new connector gets its configuration schema, a changed configuration is validated, edited sync rules are validated. Handling a connector moves it out of that state, so the scheduler's own writes don't wake it up. Sync bookkeeping and heartbeats on the connector document don't wake it up either, which keeps the number of pings to the data source where it was. Schedules are checked by the regular poll.

The job execution services wake up for a job they can start (new or suspended) and for a job that ended, because that frees its connector and a slot for the next pending job. Progress and heartbeat writes of running jobs keep the status `in_progress` and are ignored.

A service's connectors are the ones in its `connectors` configuration, and with `service.service_types` the connectors of those types. A sync job only names its connector, so a job execution service remembers which connectors are its own. A poll searches the pending jobs first and reads the connectors only when there is one, so the service learns about connectors from the answers, from the polls that found a job, and by reading its connectors once when an answer has a job of a connector it has not seen. The jobs of a connector that turned out to be another service's do not wake it up again. The streaming job execution service reads its connectors on every poll, because it reads the streaming job of a connector by an id that comes from the connector.

The job cleanup service works on a timer and does not wait for changes.

### Streaming

A connector has one streaming job, the document `<connector id>-streaming`, see [STREAMING.md](STREAMING.md). It is written in place through every status, so only the status of a write tells whether it matters.

The streaming job and the content syncs of its connector take turns, so each of the two services also wakes up when the other one is done:

- The streaming service wakes up for a streaming job it can claim: one that is `pending` or `suspended`, and one that is `canceling` while its worker did not report for `service.streaming_takeover_timeout` seconds, which it claims to end it.
- The streaming service wakes up for a `full` or `incremental` job that ended as `completed`, `canceled` or `error`, because the streaming job is not claimed while a content sync is waiting or running.
- The content service wakes up for a streaming job that is `suspended`, `canceled` or `error`, because a content sync does not start while a worker holds the streaming job.
- A worker saves the position of the job and renews its lease every few seconds. These writes keep the status `in_progress` and wake no service up. Each one costs the services that ask for the job one request, at most once per `service.wait_for_changes_min_interval`.
- While a streaming job runs the sync jobs index is written to all the time. A job that can start is then noticed within `service.wait_for_changes_min_interval` seconds.

The scheduler moves the streaming job between the states no worker is in, and wakes up for what a user changes on the connector:

| Change | Wakes the scheduler up |
|---|---|
| `scheduling.streaming.enabled` turned on or off, also by a worker that ends a canceled job | yes |
| A stream selected for streaming, no longer selected, or its cursor field changed | yes |
| Configuration saved, sync rules edited | yes, as for every connector |
| `restart.next_attempt_at` of a failed job has passed | no, the first poll after it |
| `release_at` of a job that was turned off has passed | no, the first poll after it |
| A job whose worker stopped reporting is taken over, or ended when streaming is off | no, the first poll after its lease ran out |
| The job document was deleted | no, the next poll creates it |
| Pipeline or index name changed | no, the next poll |

The answer holds `scheduling` and `selected_streams` of the connectors that were written to. The scheduler remembers the values it last acted on per connector, and wakes up when one differs. Its own writes, heartbeats and sync bookkeeping leave the values as they are.

A change that the scheduler turns into a status of the job reaches the streaming service through the job: turning streaming on moves the job from `canceled` to `pending`, which wakes the streaming service up.

## Settings

| Setting | Default | Meaning |
|---|---|---|
| `service.wait_for_changes` | `true` | Turns waiting for changes on or off |
| `service.wait_for_changes_min_interval` | `1` | Minimum seconds between two wake-ups caused by a change, and between two requests |
| `service.idling` | `3` | Longest time between two polls, and the time the service sleeps when it can't wait for changes |
| `service.idling_after_error` | `30` | Seconds the service waits after a poll that failed. It does not ask for changes during that time |
| `service.data_source_check_interval` | `30` | Seconds between two checks of a connector's data source. A wake-up does not check it more often, except for a changed configuration and edited sync rules |

## Fallback

Waiting for changes never stops the service from working. When it can't be used, the service sleeps `service.idling` seconds between polls. It uses no other mechanism.

| Case | What happens |
|---|---|
| `service.wait_for_changes: false` | No request is sent |
| Elasticsearch does not have the endpoint: `GET /_capabilities?method=POST&path=/_connector/_wait&capabilities=wait_for_match` does not answer `"supported": true`, or the request is refused with 400, 404 or 405 | One info line. The check is repeated every 10 minutes, so the endpoint is picked up after an upgrade |
| The request is refused with 403 | One info line that names the missing `monitor_connector` cluster privilege. The request is tried again every 10 minutes, so a fixed privilege is picked up |
| Connection error, timeout, 408, 429, 5xx | Sleeps for the rest of that round, tries again in the next one |
| An index does not exist yet | The request is held until it is created, and the service polls then |

The request needs the `monitor_connector` cluster privilege, which `manage_connector` includes. The API keys created by `connectors api_key create` have `manage_connector`.

## Load

A busy index does not turn into a busy loop:

- Wake-ups are at least `service.wait_for_changes_min_interval` apart.
- Requests are at least `service.wait_for_changes_min_interval` apart.
- A write that matches the filters and not the rule of the service costs one request. It does not run the service loop.
- A write that matches no filter is not answered at all.

Each service holds one connection to Elasticsearch open while it waits.

A running sync writes its job document every 10 seconds. Each of these writes is reported to the job execution service for its job type and to the scheduler, and ignored by them.

## Checkpoints

The service remembers the checkpoints of the last answer and sends them with the next request.

- The first request has `-1` for both indices. Elasticsearch answers it at once with the current checkpoints and no documents, and the service polls once more, so nothing written before that point is missed. The same happens for an index that is created later: the request is held while the index does not exist.
- Writes made while the service was not waiting, for example during its loop or while Elasticsearch was unreachable, are in the next answer.
- If more than 100 connectors or sync jobs changed, the answer says it is truncated and the service polls.
- If a checkpoint goes backwards, the index was replaced behind its alias. The answer has no documents for it, so the service polls and goes on from the new checkpoint.

## Limits

- Changes the service does not wake up for are found by the regular poll: a changed schedule, a connector in `error` that recovers, a job that became idle.
- While matching documents are written all the time, a new job can wait up to `service.wait_for_changes_min_interval` seconds.
- After Elasticsearch was unreachable, the service notices work at the end of the current polling interval, and reacts right away again from then on.
- The scheduler handles at most `service.max_concurrent_scheduling_tasks` (4) connectors per poll, as before. A service with more connectors than that can wake up for a changed connector and reach it a few polls later.
