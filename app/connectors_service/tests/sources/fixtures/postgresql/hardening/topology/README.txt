Topology, authentication and uvloop scenarios of the PostgreSQL hardening run.
Run from this directory. The Elasticsearch of these runs listens on 19520 (PGH_ES).

Prerequisites
  an Elasticsearch with the streaming job type on 19520
  ./mkpair.sh 17 19522 19523         PostgreSQL 17 primary pgh-t-pg17a and physical standby pgh-t-pg17b on network pgh-t-net
  ./mkpair.sh 16 19524 19525         the same for 16
  standalone servers: pgh-t-pg17s (19529), pgh-t-auth (19530, TLS with certs/good.crt), pgbouncer pgh-t-bouncer (19526)
  and pgh-t-bouncer0 (19531, max_prepared_statements = 0), stock Elasticsearch on 19527 and 19528: see the docker run lines in the report

Scenarios (./bg.sh <name> <script> <args> runs one in the background, output in logs/out-<name>.txt, service log in logs/service-*.log)
  t1_failover.py <major> <primary port> <standby port> [failover-slot] [lagging-standby]
      rebuild the pair with mkpair.sh before every run; for failover-slot add: -c sync_replication_slots=on
      with held-back the stream has to continue after the failover; make the pair with: -c sync_replication_slots=on -c synchronized_standby_slots=standby_slot
      (the promoted server keeps the setting and the scenario starts pg_receivewal on the slot it names, in place of a new standby)
      without it every failover has to end in a resync error, also with failover-slot and manual-slot
  t2_standby.py <major> <primary port> <standby port> [quick]
  PGH_PG_PORT=19529 t3_pgbouncer.py            (T3_BOUNCER=19531 T3_ID=0 for the pgbouncer without prepared statements)
  PGH_ES=http://localhost:<port> PGH_PG_PORT=19529 t4_stock.py <label>      (T4_SKIP_RESUME=1 skips the three kill and resume rounds,
      ALLOW_ES_VERSION_MISMATCH=true for an Elasticsearch older than the connectors version)
  t5_auth.py                                   
  PGH_PG_PORT=19530 t6_uvloop.py [default]

Cleanup
  docker rm -f $(docker ps -aq --filter name=pgh-t-); docker network rm pgh-t-net; kill $(cat es.pid)

Round two
  PGH_T_PREFIX names the containers of mkpair.sh and of t1 and t2 (default pgh-t-), PGH_LOGS the log directory.
  t1_failover.py <major> <primary port> <standby port> [failover-slot | manual-slot] [lagging-standby] [write-past]
      manual-slot creates the slot of the connector on the standby (PostgreSQL 16), lagging-standby stops the standby
      before the primary dies, write-past lets the new primary write past the stored position
  t7_conflict.py <major> <primary port> <standby port>      pair made with: PGH_T_FEEDBACK= mkpair.sh <major> <ports>
  t5_auth.py and t6_uvloop.py: T5_PORT and T5_CONTAINER name the TLS server, PGH_CERTS the directory with good.crt, good.key,
      bad.crt and bad.key. The server has them in /var/lib/postgresql, serves server.crt and server.key (copies of good.*)
      and has ssl, ssl_cert_file and ssl_key_file set with ALTER SYSTEM, so that t5 can turn TLS off and swap the certificate
  t3_pgbouncer.py: pgbouncer needs auth_type = scram-sha-256 with a userlist that has the password of pghc in plain text,
      pool_mode = transaction and ignore_startup_parameters = extra_float_digits

