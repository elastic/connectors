#!/bin/bash
# Every scenario of the three rounds once, one after the other because they share ports. Output in logs/final/, misc6/logs/final/
# and upgrade/logs/final/, counted by final_table.py. The upgrade scenarios run when MDBH_OLD_DIR is set.
cd "$(dirname "$0")"
PY=${PY:-$(cd ../../../../.. && pwd)/.venv/bin/python}
L=logs/final
mkdir -p $L misc6/$L upgrade/$L
base=${MDBH_PORT_BASE:-19750}
prefix=${MDBH_PREFIX:-mdbh}
export MDBH_IDLE=60

$PY -u s1_shapes.py > $L/s1.out 2>&1
$PY -u s3_compete.py 10 > $L/s3_compete.out 2>&1
$PY -u s6_es_faults.py 10 > $L/s6.out 2>&1
$PY -u s7_scale.py load --docs 1000000 > $L/s7_load.out 2>&1
$PY -u s8_misc.py > $L/s8.out 2>&1
$PY -u r6_rules.py > $L/r6.out 2>&1
$PY -u r4_security.py auth > $L/r4_auth.out 2>&1
$PY -u r5_srv.py > $L/r5_srv.out 2>&1
$PY -u r8_secondary.py --seed 15 --rate 600 --docs 20000 > $L/r8.out 2>&1
$PY -u r10_natural.py --docs 1500000 > $L/r10.out 2>&1
$PY -u r1_resume.py --docs 1000000 --kills 8 --payload 100 --rate 300 --seed 71 --action mix --checkpoint 30 --gap 40 > $L/r1_legacy_7.out 2>&1
$PY -u r1_resume.py --docs 150000 --kills 4 --zoo --seed 75 > $L/r1_zoo.out 2>&1
$PY -u r1_resume.py --docs 150000 --kills 4 --zoo --seed 76 --tail > $L/r1_zoo_tail.out 2>&1
$PY -u r7_tail.py legacy tail kills lost --docs 1000000 --rate 600 --seed 31 > $L/r7_7.out 2>&1
$PY -u -c "import harness as h; h.start_sharded()" > $L/r2_sharded.out 2>&1
$PY -u r2_brackets.py "mongodb://localhost:$((base + 23))/" --sharded >> $L/r2_sharded.out 2>&1

for image in mongo:6.0 mongo:8.0 mongo:7; do
  tag=${image#mongo:}
  export MDBH_MONGO_IMAGE=$image
  $PY -u s2_semantics.py > $L/s2_$tag.out 2>&1
  $PY -u s3_kill.py 10 stream double term handoff snapshot --docs 30000 --payload 2000 --seed 2${tag%%.*} > $L/s3_kill_$tag.out 2>&1
  $PY -u s4_rs3.py failover 12 --docs 30000 --payload 2000 --seed 1${tag%%.*} > $L/s4_failover_$tag.out 2>&1
  $PY -u s4_rs3.py secondary_lag > $L/s4_lag_$tag.out 2>&1
  $PY -u s5_sharded.py > $L/s5_$tag.out 2>&1
  $PY -u r4_security.py tls > $L/r4_tls_$tag.out 2>&1
  $PY -u r1_resume.py --docs 1000000 --kills 8 --payload 100 --rate 300 --seed 6${tag%%.*} --action mix --checkpoint 30 --gap 40 --tail > $L/r1_tail_$tag.out 2>&1
  $PY -u r1_resume.py --docs 400000 --kills 8 --payload 100 --rate 300 --seed 3${tag%%.*} --action mongo --checkpoint 10 --gap 6 --tail > $L/r1_mongo_tail_$tag.out 2>&1
  $PY -u r1_resume.py --docs 400000 --kills 8 --payload 100 --rate 300 --seed 4${tag%%.*} --action mongo --checkpoint 10 --gap 6 > $L/r1_mongo_legacy_$tag.out 2>&1
  if [ $image != mongo:7 ]; then
    $PY -u r7_tail.py tail kills lost --docs 1000000 --rate 600 --seed 2${tag%%.*} > $L/r7_$tag.out 2>&1
  fi
  $PY -u -c "import harness as h; h.start_single(f'{h.PREFIX}-r2-mongo', h.port(16))" > $L/r2_$tag.out 2>&1
  for flags in "" "--collation" "--clustered" "--big --chunk 4" "--big --chunk 1000"; do
    $PY -u r2_brackets.py "mongodb://localhost:$((base + 16))/?directConnection=true" --direct $flags >> $L/r2_$tag.out 2>&1
  done
  docker rm -f -v $prefix-r2-mongo > /dev/null 2>&1
done
unset MDBH_MONGO_IMAGE MDBH_IDLE

cd misc6
$PY -u m6_idle.py > $L/m6_idle.out 2>&1
$PY -u m6_rollback.py > $L/m6_rollback.out 2>&1
$PY -u m6_tls.py > $L/m6_tls.out 2>&1
$PY -u m6_blackhole.py stream full fulltail --hold 45 --hold 150 > $L/m6_blackhole.out 2>&1
$PY -u m6_blackhole.py stream full fulltail --hold 300 --mode c2s > $L/m6_blackhole_c2s.out 2>&1
$PY -u m6_blackhole.py variants > $L/m6_blackhole_variants.out 2>&1
$PY -u m6_esblackhole.py 4 > $L/m6_esblackhole.out 2>&1
cd ..

if [ -n "$MDBH_OLD_DIR" ]; then
  cd upgrade
  $PY -u u1.py old zoo plain window kill block foreign > $L/u1.out 2>&1
  $PY -u u1.py old_mstop2 mstop > $L/u1_mstop.out 2>&1
  $PY -u u2.py > $L/u2.out 2>&1
  $PY -u u3.py old sweepkill collide > $L/u3.out 2>&1
  cd ..
fi
$PY final_table.py
