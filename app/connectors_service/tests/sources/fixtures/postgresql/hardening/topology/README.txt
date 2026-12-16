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
  t2_standby.py <major> <primary port> <standby port> [quick]
  PGH_PG_PORT=19529 t3_pgbouncer.py            (T3_BOUNCER=19531 T3_ID=0 for the pgbouncer without prepared statements)
  PGH_ES=http://localhost:<port> PGH_PG_PORT=19529 t4_stock.py <label>      (T4_SKIP_RESUME=1 skips the three kill and resume rounds,
      ALLOW_ES_VERSION_MISMATCH=true for an Elasticsearch older than the connectors version)
  t5_auth.py                                   
  PGH_PG_PORT=19530 t6_uvloop.py [default]

Cleanup
  docker rm -f $(docker ps -aq --filter name=pgh-t-); docker network rm pgh-t-net; kill $(cat es.pid)
