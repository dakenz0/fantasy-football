#!/bin/sh
# Start the PostgreSQL replica (streaming replication).
# On the first start it copies the primary with pg_basebackup and runs in hot standby mode:
# it accepts only reads and keeps applying the WAL stream from the primary.
set -e
export PGDATA=/var/lib/postgresql/data

if [ ! -s "$PGDATA/PG_VERSION" ]; then
  echo "[replica] waiting for primary..."
  until pg_isready -h postgres-primary -p 5432 -U "$POSTGRES_USER" >/dev/null 2>&1; do sleep 1; done
  echo "[replica] copying data from primary (pg_basebackup)..."
  mkdir -p "$PGDATA"
  chown -R postgres:postgres "$PGDATA"
  chmod 0700 "$PGDATA"
  # -R  : create standby.signal and primary_conninfo (the replica connects to the primary by itself)
  # -X stream : stream WAL in parallel while copying
  # -S  : use the replication slot created on the primary
  su-exec postgres pg_basebackup \
    -d "host=postgres-primary port=5432 user=replicator password=${REPLICATION_PASSWORD} application_name=replica1" \
    -D "$PGDATA" -R -X stream -S replica_slot -P
  echo "[replica] copy is ready"
fi

exec su-exec postgres postgres -c hot_standby=on -c hot_standby_feedback=on
