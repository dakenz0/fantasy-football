// OUTBOX RELAY: reads unpublished rows from the outbox table and publishes them to Kafka (team-events).
//
// Why: team-service cannot write to PostgreSQL and to Kafka atomically (they are two different systems,
// "dual write"). So the event is written to the outbox in the same transaction as the transfer,
// and this process delivers it to Kafka. If Kafka is down, events wait in the outbox and go out later.
// Guarantee: at-least-once (a crash between send and UPDATE sends the event again),
// so consumers deduplicate by outbox id.
const { primary } = require('./lib/db');
const { createProducer, TOPICS } = require('./lib/kafka');
const { log, sleep } = require('./lib/log');

const producer = createProducer();
const BATCH = 100;

async function publishBatch() {
  const client = await primary.connect();
  try {
    await client.query('BEGIN');
    // SKIP LOCKED: if we run several relays, they do not take the same rows.
    const { rows } = await client.query(
      `SELECT id, aggregate_id, event_type, payload, created_at FROM outbox
        WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, [BATCH]);
    if (rows.length === 0) { await client.query('COMMIT'); return 0; }

    await producer.send({
      topic: TOPICS.TEAM_EVENTS,
      acks: -1,
      messages: rows.map((r) => ({
        key: r.aggregate_id, // team_id -> events of one team go to one partition, in order
        value: JSON.stringify({ outboxId: Number(r.id), type: r.event_type, payload: r.payload, createdAt: r.created_at }),
        headers: { 'content-type': 'application/json', 'event-type': r.event_type },
      })),
    });
    await client.query('UPDATE outbox SET published_at = now() WHERE id = ANY($1)', [rows.map((r) => r.id)]);
    await client.query('COMMIT');
    log(`published ${rows.length} event(s) from outbox: ${[...new Set(rows.map((r) => r.event_type))].join(', ')}`);
    return rows.length;
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    client.release();
  }
}

async function main() {
  await producer.connect();
  log('outbox relay started');
  for (;;) {
    try {
      const n = await publishBatch();
      if (n < BATCH) await sleep(500);
    } catch (err) {
      log('publish failed, will retry:', err.message);
      await sleep(2000);
    }
  }
}

main().catch((e) => { log('fatal:', e.message); process.exit(1); });
process.on('SIGTERM', async () => { await producer.disconnect().catch(() => {}); process.exit(0); });
