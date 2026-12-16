#!/bin/bash
# Resume at every position through mongos, then the sharded ladder.
cd "$(dirname "$0")"
mkdir -p logs
PY=${PY:-../../../../../.venv/bin/python}
mongos=$((${MDBH_PORT_BASE:-19750} + 23))
$PY -u -c "import harness as h; h.start_sharded()" > logs/r2_sharded.out 2>&1
$PY -u r2_brackets.py "mongodb://localhost:$mongos/" --sharded >> logs/r2_sharded.out 2>&1
$PY -u s5_sharded.py > logs/s5_sharded.out 2>&1
