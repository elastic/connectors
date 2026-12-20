#!/bin/bash
# runx.sh <out name> <script> [args]: runs a scenario, output in logs/out-<name>.txt.
# PGHX_SRC=<path of a repository> runs the service of another commit.
cd "$(dirname "$0")"
mkdir -p logs
name=$1; shift
../../../../../../.venv/bin/python "$@" > logs/out-$name.txt 2>&1
