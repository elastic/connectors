#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Pass/fail counts per scenario from results.jsonl.  python summary.py [since ISO time] [prefix]"""

import collections
import json
import sys

since = sys.argv[1] if len(sys.argv) > 1 else ""
prefix = sys.argv[2] if len(sys.argv) > 2 else ""
counts = collections.OrderedDict()
for line in open("results.jsonl"):
    r = json.loads(line)
    if r["at"] < since or not r["scenario"].startswith(prefix):
        continue
    c = counts.setdefault(r["scenario"], [0, 0])
    c[0] += r["passed"]
    c[1] += 1
for name, (passed, total) in counts.items():
    print(f"{name}: {passed}/{total}")
