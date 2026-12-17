#!/bin/sh
# Runs once, on the first start of the primary (docker-entrypoint-initdb.d).
# Creates the replication user and a physical replication slot.
set -e
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
  CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD '${REPLICATION_PASSWORD}';
  -- The slot makes sure the primary does not delete WAL that the replica has not received yet.
  SELECT pg_create_physical_replication_slot('replica_slot');
EOSQL
# Allow the replica to connect in replication mode.
echo "host replication replicator all scram-sha-256" >> "$PGDATA/pg_hba.conf"
