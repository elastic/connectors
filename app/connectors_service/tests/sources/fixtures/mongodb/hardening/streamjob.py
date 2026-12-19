#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Checks on the one streaming job of a connector: failures since a mark, and whether one worker keeps it."""

import time

import harness as h


def _failures(job):
    """(when, error) of every failure the job document still shows."""
    if not job:
        return {}, None
    failed = {
        e.get("at"): (e.get("reason") or "")[:160]
        for e in job.get("events") or []
        if e.get("to") == "error"
    }
    return failed, (job.get("restart") or {}).get("last_error_at")


class Watch:
    """Failures of the streaming jobs since the last `mark()`.

    A failed job is started again by the scheduler, so its status only shows a failure during the backoff.
    """

    def __init__(self, conns):
        self.conns = list(conns)
        self.mark()

    def mark(self):
        self.seen = {c.id: _failures(c.streaming_job()) for c in self.conns}

    def since(self):
        """connector id -> [(when, error)], only connectors whose job failed."""
        found = {}
        for conn in self.conns:
            job = conn.streaming_job()
            failed, last_at = _failures(job)
            seen, seen_last_at = self.seen.get(conn.id, ({}, None))
            new = [(at, error) for at, error in failed.items() if at not in seen]
            if not new and last_at != seen_last_at and last_at is not None:
                # The events keep the last 20 status changes, the restart record keeps the last failure.
                restart = job.get("restart") or {}
                new = [(last_at, (restart.get("last_error") or "")[:160])]
            if not new and job and job["status"] == "error" and not failed:
                new = [(None, (job.get("error") or "")[:160])]
            if new:
                found[conn.id] = new
        return found


def claim(conn):
    job = conn.streaming_job() or {}
    events = job.get("events") or []
    return {
        "status": job.get("status"),
        "worker_id": job.get("worker_id"),
        "write_epoch": job.get("write_epoch"),
        "generation": job.get("generation"),
        "restarts": (job.get("restart") or {}).get("count") or 0,
        "last_event": events[-1].get("at") if events else None,
    }


def unsettled(conns, seconds=12, timeout=300):
    """Connectors whose job does not run under one claim for `seconds`: connector id -> the two observations.

    Waits up to `timeout` for every job to run first, a failed one waits for its next attempt.
    """
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if all(claim(c)["status"] == "in_progress" for c in conns):
            break
        time.sleep(1)
    first = {c.id: claim(c) for c in conns}
    time.sleep(seconds)
    second = {c.id: claim(c) for c in conns}
    return {
        c.id: (first[c.id], second[c.id])
        for c in conns
        if first[c.id]["status"] != "in_progress" or first[c.id] != second[c.id]
    }


def turn_off(conn, timeout=120):
    """Turns streaming off and waits for the job to end as canceled. Returns its last status."""
    conn.set_keep_alive(False)
    job = conn.streaming_job()
    if job is None:
        return None
    try:
        return h.wait_for(
            f"the streaming job of {conn.id} to be canceled",
            lambda: (
                (conn.streaming_job() or {"status": "canceled"})["status"] == "canceled"
                and "canceled"
            ),
            timeout,
        )
    except TimeoutError:
        return (conn.streaming_job() or {}).get("status")


def running(conn, timeout=300):
    """Waits for the streaming job to run."""
    return h.wait_for(
        f"{conn.id} streaming",
        lambda: (lambda j: j if j and j["status"] == "in_progress" else None)(
            conn.streaming_job()
        ),
        timeout,
    )
