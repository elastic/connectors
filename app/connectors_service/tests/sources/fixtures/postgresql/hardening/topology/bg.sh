#!/bin/bash
# bg.sh <output name> <script and args...>: runs a scenario in the background, output in logs/out-<name>.txt
cd "$(dirname "$0")"
PY=../../../../../../.venv/bin/python
mkdir -p logs
name=$1; shift
nohup $PY "$@" > logs/out-$name.txt 2>&1 &
echo "started $name pid $!"
