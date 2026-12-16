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


# These scenarios cancel jobs that may have ended and write to connectors the service writes to at the same time.
_module.Conn.cancel = _cancel
_module.Conn.select = _select
_module.Conn.set_keep_alive = _set_keep_alive
globals().update(
    {name: value for name, value in vars(_module).items() if not name.startswith("__")}
)
