#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""The harness of the MongoDB hardening scenarios, for the scenarios in this one. Logs, configuration and results stay in this directory."""

import importlib.util
import os

_here = os.path.dirname(os.path.abspath(__file__))
os.environ.setdefault("MDBH_WORK", _here)
os.environ.setdefault("MDBH_PREFIX", "sfen")
os.environ.setdefault("MDBH_PORT_BASE", "19550")
# The fencing runs use a stock Elasticsearch, one port above the prototype.
os.environ.setdefault(
    "MDBH_ES_URL", f"http://localhost:{int(os.environ['MDBH_PORT_BASE']) + 1}"
)
_path = os.path.join(_here, "..", "..", "mongodb", "hardening", "harness.py")
_spec = importlib.util.spec_from_file_location("mongodb_hardening_harness", _path)
_module = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_module)
globals().update(
    {name: value for name, value in vars(_module).items() if not name.startswith("__")}
)
