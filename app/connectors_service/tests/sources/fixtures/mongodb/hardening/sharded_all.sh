#!/bin/bash
# Resume at every position through mongos, then the sharded ladder. Output in logs/ of MDBH_WORK or of this directory.
cd "$(dirname "$0")"
L=${MDBH_WORK:-.}/logs
mkdir -p "$L"
PY=${PY:-../../../../../.venv/bin/python}
mongos=$((${MDBH_PORT_BASE:-19750} + 23))
$PY -u -c "import harness as h; h.start_sharded()" > "$L/r2_sharded.out" 2>&1
$PY -u r2_brackets.py "mongodb://localhost:$mongos/" --sharded >> "$L/r2_sharded.out" 2>&1
$PY -u s5_sharded.py "$@" > "$L/s5_sharded.out" 2>&1
