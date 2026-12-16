# Long polling the connector indices

The connector service polls `.elastic-connectors` and `.elastic-connectors-sync-jobs` every `service.idling` seconds (30 by default). With long polling it also wakes up as soon as a document it has to act on is written. A requested sync starts within a fraction of a second, where it used to take up to `service.idling` seconds.

## What it does

Between two polls a service holds one request per watched index open:

```
GET <index>/_fleet/global_checkpoints?wait_for_advance=true&wait_for_index=true&checkpoints=<last seen>&timeout=<time left>
```

Elasticsearch answers when the index is written to, or when the timeout passes. After a write the service searches for documents above the last checkpoint that match its wake-up query. If there is one, it runs its loop right away. If there is none, it keeps waiting. The polling interval stays the upper bound, so without writes the service behaves as before.

| Service | Index | Wake-up query |
|---|---|---|
| Job scheduling | `.elastic-connectors` | connectors of this service with status `created` or `configured`, with edited sync rules, or whose `scheduling.streaming.enabled` or streams selected for streaming changed |
| Content sync job execution | `.elastic-connectors-sync-jobs` | `full` and `incremental` jobs of this service's connectors that are not `in_progress` or `canceling`, and their `streaming` jobs that stopped |
| Access control sync job execution | `.elastic-connectors-sync-jobs` | `access_control` jobs of this service's connectors that are not `in_progress` or `canceling` |
| Streaming sync job execution | `.elastic-connectors-sync-jobs` | `streaming` jobs of this service's connectors that are `pending` or `suspended`, or `canceling` without a worker, and their `full` and `incremental` jobs that ended |

The scheduler only reads `.elastic-connectors`. It wakes up for the states it acts on right away: a new connector gets its configuration schema, a changed configuration is validated, edited sync rules are validated. Handling a connector moves it out of that state, so the scheduler's own writes don't wake it up. Sync bookkeeping and heartbeats on the connector document don't wake it up either, which keeps the number of pings to the data source where it was. Schedules are checked by the regular poll.

The job execution services wake up for a job they can start (new or suspended) and for a job that ended, because that frees its connector and a slot for the next pending job. Progress and heartbeat writes of running jobs keep the status `in_progress` and are ignored.

The job cleanup service works on a timer and does not long poll.

### Streaming

A connector has one streaming job, the document `<connector id>-streaming`, see [STREAMING.md](STREAMING.md). It is written in place through every status, so only the status of a write tells whether it matters.

The streaming job and the content syncs of its connector take turns, so each of the two services also wakes up when the other one is done:

- The streaming service wakes up for a streaming job it can claim: one that is `pending` or `suspended`, and one that is `canceling` while its worker did not report for `service.streaming_takeover_timeout` seconds, which it claims to end it.
- The streaming service wakes up for a `full` or `incremental` job that ended as `completed`, `canceled` or `error`, because the streaming job is not claimed while a content sync is waiting or running.
- The content service wakes up for a streaming job that is `suspended`, `canceled` or `error`, because a content sync does not start while a worker holds the streaming job.
- A worker saves the position of the job and renews its lease every few seconds. These writes keep the status `in_progress` and wake no service up. Each one costs the services that watch the index a small search, at most once per `service.long_poll_min_interval` and once per 5 intervals after a burst of 10.
- While a streaming job runs the sync jobs index is written to all the time. A job that can start is then noticed within 5 seconds, where a quiet index takes about a second.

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

`scheduling.streaming.enabled` and `selected_streams` are not mapped, so a query can't select them. The scheduler remembers the values it last acted on per connector, and the search after a write returns the values of the connectors that were written to. It wakes up when one differs. Its own writes, heartbeats and sync bookkeeping leave the values as they are.

A change that the scheduler turns into a status of the job reaches the streaming service through the job: turning streaming on moves the job from `canceled` to `pending`, which wakes the streaming service up.

## Settings

| Setting | Default | Meaning |
|---|---|---|
| `service.long_poll` | `true` | Turns long polling on or off |
| `service.long_poll_min_interval` | `1` | Minimum seconds between two wake-ups, and between two requests for the same index |
| `service.idling` | `30` | Longest time between two polls, as before |

## Fallback

Long polling never stops the service from working. When it can't be used, the service sleeps `service.idling` seconds between polls.

| Case | What happens |
|---|---|
| `service.long_poll: false` | No request is sent |
| Elasticsearch refuses the request with a 4xx status other than 408 and 429: missing privilege (403), unknown endpoint (400, 404, 405, 410), an alias with several indices or an index with several shards (400) | One info line with the reason. The request is tried again every 10 minutes, so a fixed privilege is picked up |
| Connection error, timeout, 408, 429, 5xx | Sleeps for the rest of that round, tries again in the next one |
| The index does not exist yet | The request waits for it. The service wakes up when the first document it has to act on is written |

The request needs the `monitor` index privilege on the alias it is sent to. API keys generated by Kibana (`all` on `.elastic-connectors*`) and the keys Fleet gives to connector agents (`monitor` on `.elastic-connectors*`) have it.

The endpoint is internal in Elastic Cloud Serverless, so the service is expected to fall back there.

## Load

A busy index does not turn into a busy loop:

- Wake-ups are at least `service.long_poll_min_interval` apart.
- Requests for the same index are at least `service.long_poll_min_interval` apart. An index that keeps being written to is asked 10 times at that pace, then once per 5 intervals.
- A write that does not match the wake-up query costs the request that reported it and one or two small searches. It does not run the service loop.

Each service holds one connection to Elasticsearch open while it waits.

Measured with one service process that runs ten connectors, per minute:

| | Loop iterations per service | Requests without long polling | Requests with long polling |
|---|---|---|---|
| No sync running | 2.0 | 92 | 96 |
| 1 sync running | 2.0 | 133 | 162 |
| 10 syncs running | 2.0 | 511 | 527 |

A running sync writes its job document every 10 seconds. Each of these writes is reported to the two job execution services and ignored by them.

## Checkpoints

The service remembers the last checkpoints it saw per index, and the highest sequence number it has searched.

- A write is searchable only after a refresh. The service looks for it right after the checkpoint advanced, and again after 1 and 2 seconds if it is not searchable yet.
- If the checkpoints go backwards, the index was recreated or replaced behind its alias. The service starts over from the beginning of the new index.
- While a primary shard moves or Elasticsearch restarts the request fails. The service polls on the interval until it works again, and then reads the checkpoints before it waits on them.
- Writes made while the service was not waiting, for example during its loop, are found by the next wait.
- Elasticsearch only waits on indices with one primary shard, which is what the connector indices have. For any other index the service falls back.

## Limits

- A write that becomes searchable more than 2 seconds after it was acknowledged is found by the next regular poll.
- Changes the service does not wake up for are found by the regular poll: a changed schedule, a connector in `error` that recovers, a job that became idle.
- While the watched index is written to all the time, a new job can wait up to 5 seconds (5 minimum intervals).
- A wait can end up to one second after `service.idling`, when Elasticsearch answers a held request late.
- After Elasticsearch was unreachable or the index was deleted, the service notices work at the end of the current polling interval, and reacts right away again from then on.
- The scheduler handles at most `service.max_concurrent_scheduling_tasks` (4) connectors per poll, as before. A service with more connectors than that can wake up for a changed connector and reach it a few polls later.
