#!/bin/bash
# Failure injection on three-member replica sets of MongoDB 6.0, 8.0 and 7.0, one after the other (they share ports).
cd "$(dirname "$0")"
mkdir -p logs
PY=${PY:-../../../../../.venv/bin/python}
for image in mongo:6.0 mongo:8.0 mongo:7; do
  tag=${image#mongo:}
  MDBH_MONGO_IMAGE=$image $PY -u s4_rs3.py failover ${1:-12} --docs 30000 --payload 2000 --seed ${tag%%.*} > logs/s4_failover_$tag.out 2>&1
  MDBH_MONGO_IMAGE=$image $PY -u s4_rs3.py secondary_lag > logs/s4_lag_$tag.out 2>&1
done
