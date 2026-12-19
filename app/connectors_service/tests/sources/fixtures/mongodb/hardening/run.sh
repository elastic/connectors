#!/bin/bash
# ./run.sh <label> <script.py> [args]: runs a scenario with the virtual environment of the repository, output in logs/<label>.out
cd "$(dirname "$0")"
mkdir -p logs
label=$1; shift
exec "${PY:-../../../../../.venv/bin/python}" -u "$@" > "logs/$label.out" 2>&1
