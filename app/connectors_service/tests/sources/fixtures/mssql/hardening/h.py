#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""The shared SQL streaming harness with SQL Server as its backend."""

import os
import sys

sys.path.insert(
    0,
    os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "..", "..", "streaming", "hardening"
    ),
)

import sqlh  # noqa: E402
import sqlscn  # noqa: E402

be = sqlh.MSSQL()
assert sqlscn
