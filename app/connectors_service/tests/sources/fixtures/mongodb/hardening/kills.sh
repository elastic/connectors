#!/bin/bash
# Kills of the service while streaming and around full syncs, on MongoDB 6.0, 8.0 and 7.0. Output in logs/ of MDBH_WORK or of this directory.
cd "$(dirname "$0")"
L=${MDBH_WORK:-.}/logs
mkdir -p "$L"
PY=${PY:-../../../../../.venv/bin/python}
for image in mongo:6.0 mongo:8.0 mongo:7; do
  tag=${image#mongo:}
  MDBH_IDLE=60 MDBH_MONGO_IMAGE=$image $PY -u s3_kill.py ${1:-10} stream double term handoff snapshot --docs 30000 --payload 2000 --seed ${tag%%.*} > "$L/s3_kill_$tag.out" 2>&1
done
