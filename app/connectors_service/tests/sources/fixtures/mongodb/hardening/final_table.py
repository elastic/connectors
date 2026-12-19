#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the Elastic License 2.0;
# you may not use this file except in compliance with the Elastic License 2.0.
#
"""Counts RESULT lines per scenario in the outputs of a pass, one line per output file.

python final_table.py [cut "YYYY-mm-dd HH:MM:SS" UTC]: leaves out files created before the cut. With MDBH_FINAL it reads the outputs of that directory.
"""

import calendar
import collections
import glob
import os
import re
import sys
import time

cut = (
    calendar.timegm(time.strptime(sys.argv[1], "%Y-%m-%d %H:%M:%S"))
    if len(sys.argv) > 1
    else 0
)
here = os.path.dirname(os.path.abspath(__file__))
final = os.environ.get("MDBH_FINAL")
files = (
    glob.glob(os.path.join(final, "*.out"))
    if final
    else glob.glob(os.path.join(here, "logs", "**", "*.out"), recursive=True)
    + glob.glob(os.path.join(here, "*", "logs", "**", "*.out"), recursive=True)
)
old = []
for f in sorted(files, key=lambda f: os.stat(f).st_birthtime):
    if os.stat(f).st_birthtime < cut:
        old.append(os.path.basename(f))
        continue
    counts = collections.Counter()
    crashed = False
    with open(f, errors="replace") as lines:
        for line in lines:
            m = re.search(r"RESULT ([\w.\-]+): (PASS|FAIL)", line)
            if m:
                name = m.group(1)
                name = name.split(".")[0] if name.startswith(("s1.",)) else name
                counts[(name, m.group(2))] += 1
            if line.startswith("Traceback"):
                crashed = True
    names = sorted({n for n, _ in counts})
    summary = ", ".join(
        f"{n} {counts[(n, 'PASS')]}/{counts[(n, 'PASS')] + counts[(n, 'FAIL')]}"
        for n in names
    )
    print(
        f"{time.strftime('%H:%M', time.gmtime(os.stat(f).st_birthtime))} {os.path.basename(f):28} {'CRASH ' if crashed else ''}{summary[:1500]}"
    )
print("before the cut:", len(old))
