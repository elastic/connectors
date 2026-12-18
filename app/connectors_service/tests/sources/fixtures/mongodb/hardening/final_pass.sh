#!/bin/bash
# Every scenario once, one after the other because they share ports and memory. Counted by final_table.py.
#
#   ./final_pass.sh [stage ...]
#
# Stages, all of them without arguments: single v6.0 v8.0 v7 misc6 upgrade typed job fence nolongpoll deadletter
# Output: $MDBH_FINAL (default logs/final next to this script), one .out per scenario. Service logs go to $MDBH_FINAL/work.
# upgrade and typed need MDBH_OLD_DIR, deadletter needs DLQ_ES_URL (an Elasticsearch with security, see ../../dead_letter/hardening).
# The soak is not part of it: soak3.py --hours 4. MDBH_RESUME=1 skips the scenarios whose output is already in $MDBH_FINAL.
# MDBH_ES_CONTAINER names the container of the Elasticsearch: its state is written to $MDBH_FINAL/es_state.log after every
# scenario, and the pass stops when it no longer runs, so a kill for memory does not fail every scenario after it.
here=$(cd "$(dirname "$0")" && pwd)
cd "$here"
PY=${PY:-$(cd ../../../../.. && pwd)/.venv/bin/python}
L=${MDBH_FINAL:-$here/logs/final}
mkdir -p "$L/work"
export MDBH_WORK=$L/work
base=${MDBH_PORT_BASE:-19750}
prefix=${MDBH_PREFIX:-mdbh}
stages=${*:-single v6.0 v8.0 v7 misc6 upgrade typed job fence nolongpoll deadletter}

containers() {
  docker ps -a --format '{{.Names}}' | grep "^$prefix-" | grep -v -- '-es$'
}

es_state() {
  if [ -z "$MDBH_ES_CONTAINER" ]; then
    return
  fi
  state=$(docker inspect -f '{{.State.Status}} OOMKilled={{.State.OOMKilled}}' "$MDBH_ES_CONTAINER" 2>&1)
  echo "$(date +%H:%M:%S) $1: $state" >> "$L/es_state.log"
  case $state in
    running*) ;;
    *)
      echo "Elasticsearch container $MDBH_ES_CONTAINER after $1: $state. The output of $1 is void, remove it and run again."
      exit 1
      ;;
  esac
}

run() {
  label=$1
  shift
  if [ -n "$MDBH_RESUME" ] && [ -f "$L/$label.out" ]; then
    return
  fi
  echo "$(date +%H:%M:%S) $label"
  "$PY" -u "$@" > "$L/$label.out" 2>&1
  containers | xargs docker rm -f -v > /dev/null 2>&1
  (cd "$here" && "$PY" -c "import harness as h; h.cleanup_es()" > /dev/null 2>&1)
  es_state "$label"
}

brackets() {
  label=$1
  if [ -n "$MDBH_RESUME" ] && [ -f "$L/$label.out" ]; then
    return
  fi
  "$PY" -u -c "import harness as h; h.start_single(f'{h.PREFIX}-r2-mongo', h.port(16))" > "$L/$label.out" 2>&1
  for flags in "" "--collation" "--clustered" "--big --chunk 4" "--big --chunk 1000"; do
    "$PY" -u r2_brackets.py "mongodb://localhost:$((base + 16))/?directConnection=true" --direct $flags >> "$L/$label.out" 2>&1
  done
  docker rm -f -v "$prefix-r2-mongo" > /dev/null 2>&1
}

versioned() {
  image=$1
  tag=${image#mongo:}
  n=${tag%%.*}
  export MDBH_MONGO_IMAGE=$image MDBH_IDLE=60
  run s2_$tag s2_semantics.py
  run s3_kill_$tag s3_kill.py 10 stream double term handoff snapshot --docs 30000 --payload 2000 --seed 2$n
  run s4_failover_$tag s4_rs3.py failover 12 --docs 30000 --payload 2000 --seed 1$n
  run s4_lag_$tag s4_rs3.py secondary_lag
  run s5_$tag s5_sharded.py
  run r4_tls_$tag r4_security.py tls
  run r1_tail_$tag r1_resume.py --docs 1000000 --kills 8 --payload 100 --rate 300 --seed 6$n --action mix --checkpoint 30 --gap 40 --tail
  run r1_mongo_tail_$tag r1_resume.py --docs 400000 --kills 8 --payload 100 --rate 300 --seed 3$n --action mongo --checkpoint 10 --gap 6 --tail
  run r1_mongo_legacy_$tag r1_resume.py --docs 400000 --kills 8 --payload 100 --rate 300 --seed 4$n --action mongo --checkpoint 10 --gap 6
  run r11_$tag r11_resume_twice.py 6 --docs 200000 --seed 5$n
  run r11_select_$tag r11_resume_twice.py 6 --docs 200000 --seed 7$n --select
  if [ "$image" != mongo:7 ]; then
    run r7_$tag r7_tail.py tail kills lost --docs 2500000 --rate 600 --seed 2$n
  fi
  brackets r2_$tag
  unset MDBH_MONGO_IMAGE MDBH_IDLE
}

for stage in $stages; do
  case $stage in
    single)
      export MDBH_IDLE=60
      run s1 s1_shapes.py
      run s3_compete s3_compete.py 10
      run s6 s6_es_faults.py 10
      run s7_load s7_scale.py load --docs 1000000
      run s8 s8_misc.py
      run r3 r3_oplog.py --docs 1500000
      run r6 r6_rules.py
      run r4_auth r4_security.py auth
      run r5_srv r5_srv.py
      run r8 r8_secondary.py --seed 15 --rate 600 --docs 20000
      run r10 r10_natural.py --docs 1500000
      run r1_legacy_7 r1_resume.py --docs 1000000 --kills 8 --payload 100 --rate 300 --seed 71 --action mix --checkpoint 30 --gap 40
      run r1_zoo r1_resume.py --docs 150000 --kills 4 --zoo --seed 75
      run r1_zoo_tail r1_resume.py --docs 150000 --kills 4 --zoo --seed 76 --tail
      run r7_7 r7_tail.py legacy tail kills lost --docs 2500000 --rate 600 --seed 31
      "$PY" -u -c "import harness as h; h.start_sharded()" > "$L/r2_sharded.out" 2>&1
      "$PY" -u r2_brackets.py "mongodb://localhost:$((base + 23))/" --sharded >> "$L/r2_sharded.out" 2>&1
      containers | xargs docker rm -f -v > /dev/null 2>&1
      unset MDBH_IDLE
      ;;
    v6.0 | v8.0 | v7) versioned "mongo:${stage#v}" ;;
    misc6)
      cd misc6
      export MDBH_WORK=$L/work/misc6
      mkdir -p "$MDBH_WORK"
      run m6_idle m6_idle.py
      run m6_rollback m6_rollback.py
      run m6_tls m6_tls.py
      run m6_blackhole m6_blackhole.py stream full fulltail --hold 45 --hold 150
      run m6_blackhole_c2s m6_blackhole.py stream full fulltail --hold 300 --mode c2s
      run m6_blackhole_variants m6_blackhole.py variants
      run m6_esblackhole m6_esblackhole.py 4
      export MDBH_WORK=$L/work
      cd "$here"
      ;;
    upgrade)
      if [ -z "$MDBH_OLD_DIR" ]; then
        echo "upgrade needs MDBH_OLD_DIR"
        continue
      fi
      cd upgrade
      export MDBH_WORK=$L/work/upgrade
      mkdir -p "$MDBH_WORK"
      echo "$(date +%H:%M:%S) upgrade"
      "$PY" -u u1.py old zoo plain window kill block foreign > "$L/u1.out" 2>&1
      "$PY" -u u1.py old_mstop2 mstop > "$L/u1_mstop.out" 2>&1
      "$PY" -u u2.py > "$L/u2.out" 2>&1
      "$PY" -u u3.py old sweepkill collide > "$L/u3.out" 2>&1
      export MDBH_WORK=$L/work
      cd "$here"
      containers | xargs docker rm -f -v > /dev/null 2>&1
      "$PY" -c "import harness as h; h.cleanup_es()" > /dev/null 2>&1
      ;;
    typed)
      if [ -z "$MDBH_OLD_DIR" ]; then
        echo "typed needs MDBH_OLD_DIR"
        continue
      fi
      run t1_typed_ids t1_typed_ids.py
      ;;
    job)
      run s9_ladder s9_job.py ladder 12
      run s9_ladder_select s9_job.py ladder 6 --select
      run s9_two s9_job.py two 6
      run s9_pause s9_job.py pause
      run s9_pause_select s9_job.py pause --select
      run s9_pause_lost s9_job.py pause_lost
      run s9_cancel s9_job.py cancel
      run s9_dead s9_job.py dead 4
      run s9_deleted s9_job.py deleted
      run s9_deleted_select s9_job.py deleted --select
      run s9_changes s9_job.py changes
      run s9_destination s9_job.py destination
      run s9_destination_select s9_job.py destination --select
      ;;
    fence)
      cd ../../streaming/hardening
      run f1_freeze f1_fence.py freeze 12 --takeover 10
      run f1_partition f1_fence.py partition 12 --takeover 10
      run f1_partition_hold f1_fence.py partition 3 --takeover 10 --hold 90
      run f4_idle f4_idle.py 3 --idle 60
      run f2_poison f2_health.py poison
      run f2_breaker f2_health.py breaker
      run f2_blocked f2_health.py blocked
      run f2_lag f2_health.py lag
      cd "$here"
      ;;
    nolongpoll)
      export MDBH_LONG_POLL=0 MDBH_IDLE=60
      run s3_kill_nolongpoll s3_kill.py 10 stream double term handoff snapshot --docs 30000 --payload 2000 --seed 97
      unset MDBH_LONG_POLL MDBH_IDLE
      ;;
    deadletter)
      if [ -z "$DLQ_ES_URL" ]; then
        echo "deadletter needs DLQ_ES_URL"
        continue
      fi
      cd ../../dead_letter/hardening
      export DLQ_LOGS=$L/work/dlq
      mkdir -p "$DLQ_LOGS"
      for scenario in "m1_full m1_full.py 20000 2000" "m2_legacy m2_stream_kill.py 2 legacy" "m2_tail m2_stream_kill.py 2 tail" "m3_block m3_block.py 4" "m4_same_batch m4_same_batch.py 50"; do
        set -- $scenario
        label=$1
        shift
        echo "$(date +%H:%M:%S) $label"
        MDBH_WORK=$DLQ_LOGS "$PY" -u "$@" > "$L/$label.out" 2>&1
      done
      cd "$here"
      ;;
    *) echo "unknown stage $stage" ;;
  esac
done
MDBH_FINAL=$L "$PY" final_table.py
