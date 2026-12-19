Scale and duration scenarios of the PostgreSQL hardening run.

Servers: postgres:17 on 19535 (PGH_PG_PORT) with wal_level=logical, max_slot_wal_keep_size=16GB (the last step of the ramp retains 8 GB) and
shared_preload_libraries=pg_stat_statements, and an Elasticsearch with the streaming job type on 19540 (PGH_ES).

  ../../../../../../.venv/bin/python seed_big.py     10 million and 2 million rows
  ./runx.sh x1 x1.py                 full sync of the big tables with writers, streaming catch-up, paging cost
  ./runx.sh x2 x2.py 60 100 140      SIGKILL after 60, 100 and 140 seconds of the full sync, then resume
  ./runx.sh x3 x3.py                 600 streamed tables; x3b.py reuses its database with 3 of 600 streamed
  ./runx.sh x4 x4.py                 wide rows; "x4.py jkeys" is the row that exceeds the field limit
  ./runx.sh x5 x5.py ramp            write load ramp; other phases: overload (the last step of the ramp alone), backpressure, unrelated, overrun (the last two were never run)
  ./runx.sh x6 x6.py                 full sync overlapping key moves and deletes, modes full and streaming
  ./runx.sh x7 x7.py 75              soak of 75 minutes
  ./runx.sh x8 x8.py 1500000 0.3     WAL the two slots of a connector retain during a full sync under write load; the second argument
                                     is the pause of the writers, without it they write more WAL than max_slot_wal_keep_size=8GB keeps
PGH_LOGS names the log directory.
