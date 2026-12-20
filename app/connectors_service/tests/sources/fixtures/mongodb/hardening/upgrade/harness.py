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
globals().update(
    {name: value for name, value in vars(_module).items() if not name.startswith("__")}
)
