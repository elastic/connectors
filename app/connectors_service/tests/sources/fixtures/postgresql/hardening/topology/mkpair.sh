#!/bin/bash
# mkpair.sh <major> <primary port> <standby port> [extra args]: a primary and a physical standby. PGH_T_PREFIX (pgh-t-) prefixes the names of containers and network.
# PGH_T_FEEDBACK= leaves hot_standby_feedback at its default (off), where ALTER SYSTEM can change it.
V=$1; PP=$2; SP=$3; shift 3
P=${PGH_T_PREFIX:-pgh-t-}; A=${P}pg${V}a; B=${P}pg${V}b; NET=${P}net
docker network inspect $NET >/dev/null 2>&1 || docker network create $NET >/dev/null
docker rm -fv $A $B >/dev/null 2>&1
CONF="-c wal_level=logical -c max_slot_wal_keep_size=1GB -c wal_sender_timeout=60s -c max_connections=100 ${PGH_T_FEEDBACK--c hot_standby_feedback=on} -c max_replication_slots=10 -c max_wal_senders=10 -c log_min_messages=warning"
docker run -d --name $A --network $NET -e POSTGRES_PASSWORD=changeme -p 127.0.0.1:$PP:5432 postgres:$V $CONF "$@" >/dev/null
for i in $(seq 1 60); do docker exec $A psql -U postgres -h 127.0.0.1 -Atc "select 1" >/dev/null 2>&1 && break; sleep 1; done
sleep 2
docker exec $A bash -c "echo 'host replication all all scram-sha-256' >> /var/lib/postgresql/data/pg_hba.conf" 2>/dev/null || docker exec $A bash -c 'echo "host replication all all scram-sha-256" >> $PGDATA/pg_hba.conf'
docker exec $A psql -U postgres -Atc "select pg_reload_conf(); select pg_create_physical_replication_slot('standby_slot')" >/dev/null
docker run -d --name $B --network $NET -e POSTGRES_PASSWORD=changeme -e PGPASSWORD=changeme -p 127.0.0.1:$SP:5432 --entrypoint bash postgres:$V -c \
  "D=\${PGDATA:-/var/lib/postgresql/data}; mkdir -p \$D && chown postgres \$D && chmod 700 \$D && gosu postgres pg_basebackup -d \"host=$A user=postgres dbname=postgres\" -D \$D -R -X stream -S standby_slot && exec gosu postgres postgres $CONF $*" >/dev/null
for i in $(seq 1 60); do docker exec $B psql -U postgres -h 127.0.0.1 -Atc "select pg_is_in_recovery()" 2>/dev/null | grep -q t && break; sleep 1; done
echo "$A: $(docker exec $A psql -U postgres -Atc 'select version()' | cut -c1-20) standby in recovery: $(docker exec $B psql -U postgres -Atc 'select pg_is_in_recovery()')"
