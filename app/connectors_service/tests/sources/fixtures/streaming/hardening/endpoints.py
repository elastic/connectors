#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Sends the same requests to the streaming job endpoints of a live Elasticsearch and to their emulation
in the unit tests (`FakeJobsServer`), and compares the answers and the stored job after every step.

    cd app/connectors_service && PYTHONPATH=. .venv/bin/python tests/sources/fixtures/streaming/hardening/endpoints.py http://localhost:9200 [user password | api_key]

Several URLs separated by commas are the nodes of one cluster, and the requests go to them in turn.
"""

import asyncio
import copy
import sys
import time
from datetime import datetime, timedelta, timezone

from elasticsearch import ApiError, AsyncElasticsearch

from tests.test_checkpointing import FakeJobsServer

CID = f"ep-conformance-{int(time.time())}"
JOB = f"{CID}-streaming"
CHECKPOINT = f"/_connector/_sync_job/{JOB}/_checkpoint"
GET = f"/_connector/_sync_job/{JOB}"
HEADERS = {"accept": "application/json", "content-type": "application/json"}
# Set by each side from its own clock or its own bookkeeping.
TIMES = ("last_seen", "created_at", "checkpointed_at", "lease_expires_at")
IGNORED = ("connector", "trigger_method", "id", "metadata", "_primary_term", "job_type")
A = {"worker_id": "A", "write_epoch": 1}
B = {"worker_id": "B", "write_epoch": 3}
REJECTED = {
    "id": "7",
    "operation": "index",
    "stream": "public.t",
    "status": 400,
    "type": "document_parsing_exception",
    "reason": "failed to parse field [v]",
    "at": "2026-12-19T10:00:00+00:00",
}

STEPS = [
    ("create the job", "PUT", f"/_connector/{CID}/_streaming_job", None),
    ("create it again", "PUT", f"/_connector/{CID}/_streaming_job", None),
    ("no identity", "PUT", CHECKPOINT, {"position": [1]}),
    (
        "claim with a lease and an event",
        "PUT",
        CHECKPOINT,
        A
        | {
            "status": "in_progress",
            "lease_duration": "3600000ms",
            "started_at": "2026-12-19T10:00:00+00:00",
            "worker_hostname": "host",
            "event": {
                "generation": 1,
                "from": "pending",
                "to": "in_progress",
                "reason": "claimed",
            },
        },
    ),
    (
        "another worker while the lease runs",
        "PUT",
        CHECKPOINT,
        B | {"status": "in_progress", "lease_duration": "3600000ms"},
    ),
    (
        "another worker with a lower epoch",
        "PUT",
        CHECKPOINT,
        {"worker_id": "B", "write_epoch": 1},
    ),
    (
        "stale sequence number",
        "PUT",
        CHECKPOINT,
        A | {"position": [9], "if_seq_no": 0, "if_primary_term": 1},
    ),
    (
        "position with the record of rejected documents and the counters",
        "PUT",
        CHECKPOINT,
        A
        | {
            "position": {"lsn": "0/1"},
            "rejected_document_count": 2,
            "rejected_documents": [REJECTED, REJECTED | {"id": "8"}],
            "indexed_document_count": 10,
            "deleted_document_count": 1,
            "indexed_document_volume": 3000000000,
            "total_document_count": 9,
            "dead_letter_data_stream": "dead-letters",
            "dead_letter_document_count": 2,
            "dead_letter_failed_count": 0,
            "dead_letter_withheld_count": 0,
            "dead_letter_error": "boom",
            "sync_health": {"lag_seconds": 3, "caught_up": None},
            "restart": {"count": 0, "next_attempt_at": None},
            "streams": {
                "public.t": {
                    "definition": "abc",
                    "snapshot": "done",
                    "start_position": {"state": None},
                    "status": "in_progress",
                    "error": "x",
                    "indexed_document_count": 3,
                },
                "public.u": {"definition": "def", "snapshot": "pending"},
            },
        },
    ),
    (
        "stream property removed, stream removed, error cleared by a status",
        "PUT",
        CHECKPOINT,
        A
        | {
            "streams": {
                "public.t": {"status": "in_progress", "indexed_document_count": None},
                "public.u": None,
            }
        },
    ),
    ("unknown field", "PUT", CHECKPOINT, A | {"note": 1}),
    (
        "unknown stream field",
        "PUT",
        CHECKPOINT,
        A | {"streams": {"public.t": {"cursor": {}}}},
    ),
    (
        "end of the lease from the client",
        "PUT",
        CHECKPOINT,
        A | {"lease_expires_at": "2026-12-19T10:00:00Z"},
    ),
    ("lease that is too long", "PUT", CHECKPOINT, A | {"lease_duration": "90000000ms"}),
    ("null status", "PUT", CHECKPOINT, A | {"status": None}),
    ("null counter", "PUT", CHECKPOINT, A | {"total_document_count": None}),
    ("null sync_health", "PUT", CHECKPOINT, A | {"sync_health": None}),
    ("null streams", "PUT", CHECKPOINT, A | {"streams": None}),
    ("null canceled_at", "PUT", CHECKPOINT, A | {"canceled_at": None}),
    (
        "101 rejected documents",
        "PUT",
        CHECKPOINT,
        A | {"position": [5], "rejected_documents": [{"id": "1"}] * 101},
    ),
    (
        "100 rejected documents",
        "PUT",
        CHECKPOINT,
        A | {"rejected_document_count": 100, "rejected_documents": [{"id": "1"}] * 100},
    ),
    (
        "rejected document that is too large",
        "PUT",
        CHECKPOINT,
        A | {"position": [5], "rejected_documents": [{"reason": "x" * 8192}]},
    ),
    (
        "rejected document just below the bound",
        "PUT",
        CHECKPOINT,
        A | {"rejected_documents": [{"reason": "é" * 4000}]},
    ),
    (
        "rejected document that is no object",
        "PUT",
        CHECKPOINT,
        A | {"rejected_documents": [7]},
    ),
    (
        "event that is too large",
        "PUT",
        CHECKPOINT,
        A | {"event": {"reason": "x" * 8192}},
    ),
    ("completed", "PUT", CHECKPOINT, A | {"status": "completed"}),
    ("in_progress to pending", "PUT", CHECKPOINT, A | {"status": "pending"}),
    (
        "error text without a status",
        "PUT",
        CHECKPOINT,
        A | {"error": "careful", "release_at": "2026-12-20T10:00:00.000Z"},
    ),
    (
        "nulls remove error and release_at",
        "PUT",
        CHECKPOINT,
        A | {"error": None, "release_at": None},
    ),
    (
        "nulls remove the position, its time and the dead letter error",
        "PUT",
        CHECKPOINT,
        A | {"position": None, "checkpointed_at": None, "dead_letter_error": None},
    ),
    ("null position alone", "PUT", CHECKPOINT, A | {"position": None}),
    ("owner raises its epoch", "PUT", CHECKPOINT, {"worker_id": "A", "write_epoch": 2}),
    ("owner with the epoch it had", "PUT", CHECKPOINT, A | {"position": [1]}),
    (
        "short lease",
        "PUT",
        CHECKPOINT,
        {"worker_id": "A", "write_epoch": 2, "lease_duration": "8000ms"},
    ),
    (
        "another worker before it ends",
        "PUT",
        CHECKPOINT,
        B | {"lease_duration": "3600000ms"},
    ),
    ("wait", "SLEEP", 9, None),
    (
        "another worker after it ended",
        "PUT",
        CHECKPOINT,
        B | {"lease_duration": "3600000ms", "event": {"reason": "took it over"}},
    ),
    (
        "old owner after the takeover",
        "PUT",
        CHECKPOINT,
        {
            "worker_id": "A",
            "write_epoch": 2,
            "position": [99],
            "lease_duration": "1000ms",
        },
    ),
    (
        "old owner with a higher epoch while the lease runs",
        "PUT",
        CHECKPOINT,
        {"worker_id": "A", "write_epoch": 5},
    ),
    (
        "in_progress to canceled",
        "PUT",
        CHECKPOINT,
        B
        | {
            "status": "canceled",
            "canceled_at": "2026-12-19T11:00:00+00:00",
            "completed_at": "2026-12-19T11:00:00+00:00",
            "release_at": "2026-12-20T10:00:00.000Z",
        },
    ),
    (
        "another worker takes a job that does not run",
        "PUT",
        CHECKPOINT,
        {"worker_id": "scheduler", "write_epoch": 5, "status": "pending"},
    ),
    ("restart", "POST", f"/_connector/{CID}/_streaming_job/_restart", None),
    (
        "claim again",
        "PUT",
        CHECKPOINT,
        {
            "worker_id": "C",
            "write_epoch": 7,
            "status": "in_progress",
            "lease_duration": "0ms",
        },
    ),
    (
        "fail",
        "PUT",
        CHECKPOINT,
        {
            "worker_id": "C",
            "write_epoch": 7,
            "status": "error",
            "error": "boom",
            "restart": {"count": 1},
        },
    ),
    (
        "error to in_progress",
        "PUT",
        CHECKPOINT,
        {"worker_id": "C", "write_epoch": 7, "status": "in_progress"},
    ),
    (
        "error to canceled",
        "PUT",
        CHECKPOINT,
        {
            "worker_id": "scheduler",
            "write_epoch": 9,
            "status": "canceled",
            "release_at": "2026-12-20T10:00:00.000Z",
        },
    ),
    (
        "restart from canceled",
        "POST",
        f"/_connector/{CID}/_streaming_job/_restart",
        None,
    ),
    (
        "pending to suspended",
        "PUT",
        CHECKPOINT,
        {"worker_id": "scheduler", "write_epoch": 9, "status": "suspended"},
    ),
    (
        "pending to canceled",
        "PUT",
        CHECKPOINT,
        {"worker_id": "scheduler", "write_epoch": 9, "status": "canceled"},
    ),
    (
        "canceled to pending by a checkpoint",
        "PUT",
        CHECKPOINT,
        {"worker_id": "scheduler", "write_epoch": 9, "status": "pending"},
    ),
    *[
        (
            f"event {n}",
            "PUT",
            CHECKPOINT,
            {
                "worker_id": "scheduler",
                "write_epoch": 9,
                "event": {"reason": f"event {n}"},
            },
        )
        for n in range(22)
    ],
    ("streaming is turned off", "STREAMING", False, None),
    (
        "paused",
        "PUT",
        CHECKPOINT,
        {
            "worker_id": "scheduler",
            "write_epoch": 9,
            "status": "canceled",
            "release_at": "2026-12-20T10:00:00.000Z",
        },
    ),
    (
        "restart while streaming is off",
        "POST",
        f"/_connector/{CID}/_streaming_job/_restart",
        None,
    ),
    ("streaming is turned on", "STREAMING", True, None),
    (
        "restart of the paused job",
        "POST",
        f"/_connector/{CID}/_streaming_job/_restart",
        None,
    ),
]


INSTANTS = ("started_at", "completed_at", "canceled_at", "release_at")


def normalized(job):
    job = {
        k: v
        for k, v in copy.deepcopy(job).items()
        if k not in IGNORED and v is not None
    }
    # The sequence numbers of the live node count the writes to every job of its index.
    del job["_seq_no"]
    for key in INSTANTS:
        if key in job:
            job[key] = datetime.fromisoformat(job[key].replace("Z", "+00:00"))
    for key in TIMES:
        if key in job:
            job[key] = "set"
    for entry in job.get("events") or []:
        entry["at"] = "set"
    for name in ("streams", "events", "rejected_documents"):
        if job.get(name) in ({}, []):
            del job[name]
    for stream in (job.get("streams") or {}).values():
        for key in [k for k, v in stream.items() if v is None]:
            del stream[key]
    return job


def error_of(e):
    cause = e.body.get("error") if isinstance(e.body, dict) else None
    kind = cause.get("type") if isinstance(cause, dict) else None
    return (e.status_code, kind if e.status_code == 409 else None)


async def send(perform, method, path, body):
    try:
        answer = dict(
            await perform(method, path, headers=HEADERS, body=copy.deepcopy(body))
        )
    except ApiError as e:
        return error_of(e), None
    return (200, None), answer


async def main(url, user=None, password=None):
    live = AsyncElasticsearch(
        url.split(","),
        basic_auth=(user, password) if password else None,
        api_key=user if user and not password else None,
        request_timeout=30,
    )
    fake = FakeJobsServer(api=True)
    fake.now = datetime.now(timezone.utc)
    await live.perform_request(
        "PUT",
        f"/_connector/{CID}",
        headers=HEADERS,
        body={
            "index_name": f"search-{CID}",
            "name": CID,
            "service_type": "postgresql",
            "is_native": False,
        },
    )
    fake.connectors[CID] = {
        "index_name": f"search-{CID}",
        "service_type": "postgresql",
        "configuration": {},
        "scheduling": {"streaming": {"enabled": True}},
    }
    differences = 0
    for label, method, path, body in STEPS:
        if method == "SLEEP":
            await asyncio.sleep(path)
            fake.now += timedelta(seconds=path)
            continue
        if method == "STREAMING":
            scheduling = {"streaming": {"enabled": path}}
            await live.perform_request(
                "PUT",
                f"/_connector/{CID}/_scheduling",
                headers=HEADERS,
                body={"scheduling": scheduling},
            )
            fake.connectors[CID]["scheduling"] = scheduling
            continue
        real, real_answer = await send(live.perform_request, method, path, body)
        emulated, emulated_answer = await send(fake.perform_request, method, path, body)
        real_job = (await live.perform_request("GET", GET, headers=HEADERS)).body
        emulated_job = await fake.perform_request("GET", GET)
        real_job = normalized(real_job)
        emulated_job = normalized(emulated_job)
        same = real == emulated and real_job == emulated_job
        if real_answer is not None and emulated_answer is not None:
            for key in ("created", "result"):
                same = same and real_answer.get(key) == emulated_answer.get(key)
            if "_restart" in path:
                same = same and (
                    real_answer["sync_job"]["status"]
                    == emulated_answer["sync_job"]["status"]
                )
            for key in ("last_seen", "lease_expires_at"):
                same = same and (key in real_answer) == (key in emulated_answer)
        print(f"{'ok  ' if same else 'DIFF'} {label}: {real[0]} {real[1] or ''}")
        if not same:
            differences += 1
            print(f"     live     {real} {real_answer}")
            print(f"     emulated {emulated} {emulated_answer}")
            for key in sorted(set(real_job) | set(emulated_job)):
                if real_job.get(key) != emulated_job.get(key):
                    print(
                        f"     {key}: live {str(real_job.get(key))[:300]} | emulated {str(emulated_job.get(key))[:300]}"
                    )
    # The delete of the jobs of a connector is a delete by query, which conflicts with a job written since the last refresh.
    await live.indices.refresh(index=".elastic-connectors-sync-jobs")
    await live.perform_request(
        "DELETE",
        f"/_connector/{CID}",
        params={"delete_sync_jobs": "true"},
        headers={"accept": "application/json"},
    )
    await live.close()
    print(
        f"{len([s for s in STEPS if s[1] in ('PUT', 'POST')])} steps, {differences} differences"
    )
    return differences


if __name__ == "__main__":
    # The emulation is imported from the unit tests, so this runs from `app/connectors_service`.
    sys.exit(1 if asyncio.run(main(*sys.argv[1:4])) else 0)
