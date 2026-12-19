#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""The harness of the directory above, for the scenarios in this one. Logs, configuration and results stay in this directory."""

import importlib.util
import os

_here = os.path.dirname(os.path.abspath(__file__))
os.environ.setdefault("MDBH_WORK", _here)
_path = os.path.join(_here, "..", "harness.py")
_spec = importlib.util.spec_from_file_location("mongodb_hardening_harness", _path)
_module = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_module)


def _cancel(self, job_id):
    _module.api("PUT", f"/_connector/_sync_job/{job_id}/_cancel", ignore=(400, 404))


def _select(self, sync_mode="streaming"):
    _module.es.update(
        index=".elastic-connectors",
        id=self.id,
        doc={"selected_streams": [{"name": self.stream, "sync_mode": sync_mode}]},
        refresh=True,
        retry_on_conflict=8,
    )


def _set_keep_alive(self, enabled=True):
    _module.es.update(
        index=".elastic-connectors",
        id=self.id,
        doc={"scheduling": {"streaming": {"enabled": enabled}}},
        refresh=True,
        retry_on_conflict=8,
    )


def _streaming_failures(self, seen=()):
    """(time, reason) of every failure the streaming job recorded, without the ones at the times in `seen`.

    A failed job is started again by the scheduler, so its status only says `error` until then.
    """
    job = self.streaming_job() or {}
    return [
        (e.get("at"), (e.get("reason") or "")[:200])
        for e in job.get("events") or []
        if e.get("to") == "error" and e.get("at") not in seen
    ]


def _streaming_statuses(self):
    """(status, error) of the streaming job, with the last error of a job that was started again."""
    return [
        (
            j["status"],
            (j.get("error") or (j.get("restart") or {}).get("last_error") or "")[:200],
        )
        for j in self.jobs("streaming")
    ]


def _failure_times(self):
    return [at for at, _ in self.streaming_failures()]


# These scenarios cancel jobs that may have ended and write to connectors the service writes to at the same time.
_module.Conn.cancel = _cancel
_module.Conn.select = _select
_module.Conn.set_keep_alive = _set_keep_alive
_module.Conn.streaming_failures = _streaming_failures
_module.Conn.streaming_statuses = _streaming_statuses
_module.Conn.failure_times = _failure_times
globals().update(
    {name: value for name, value in vars(_module).items() if not name.startswith("__")}
)
