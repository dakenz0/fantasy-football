// Two connection pools: primary (all writes) and replica (reads).
const { Pool } = require('pg');
const cfg = require('./config');
const { log } = require('./log');

const poolOptions = { max: 10, connectionTimeoutMillis: 2000, idleTimeoutMillis: 10000, query_timeout: 5000 };
const primary = new Pool({ connectionString: cfg.PRIMARY_URL, ...poolOptions });
const replica = new Pool({ connectionString: cfg.REPLICA_URL, ...poolOptions });

// Without these handlers, a broken idle connection crashes the whole Node.js process.
primary.on('error', (e) => log('primary pool error:', e.message));
replica.on('error', (e) => log('replica pool error:', e.message));

// Run fn inside a transaction on the primary. Any error -> ROLLBACK.
async function withTransaction(fn, isolation = 'READ COMMITTED') {
  const client = await primary.connect();
  try {
    await client.query(`BEGIN ISOLATION LEVEL ${isolation}`);
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    client.release();
  }
}

// Position in the WAL after our write. The client sends it back to the read API,
// so it can read ITS OWN write (read-your-writes), even if the replica is behind.
async function currentLsn() {
  const { rows } = await primary.query('SELECT pg_current_wal_lsn()::text AS lsn');
  return rows[0].lsn;
}

// SQLSTATE (5 chars) of class 08 / 57 / 53 = connection or server problem;
// ENOTFOUND, ECONNREFUSED, connect timeout = server is not available.
function isConnectionError(err) {
  const sqlState = /^[0-9A-Z]{5}$/.test(err.code || '');
  return !sqlState || ['08', '57', '53'].includes(err.code.slice(0, 2));
}

// Read from the replica, with two safety rules:
//  1) if the client sent minLsn and the replica has not applied it yet -> read from primary;
//  2) if the replica is down -> read from primary (graceful degradation).
async function readQuery(sql, params = [], minLsn = null) {
  try {
    if (minLsn) {
      const { rows } = await replica.query(
        'SELECT COALESCE(pg_last_wal_replay_lsn() >= $1::pg_lsn, false) AS caught_up', [minLsn]);
      if (!rows[0].caught_up) {
        const res = await primary.query(sql, params);
        return { rows: res.rows, source: 'primary (replica has not reached minLsn yet)' };
      }
    }
    const res = await replica.query(sql, params);
    return { rows: res.rows, source: 'replica' };
  } catch (err) {
    if (!isConnectionError(err)) throw err; // error in the SQL itself - fallback will not help
    log('replica unavailable, fallback to primary:', err.message);
    const res = await primary.query(sql, params);
    return { rows: res.rows, source: 'primary (replica is down)' };
  }
}

module.exports = { primary, replica, withTransaction, currentLsn, readQuery };
