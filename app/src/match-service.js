// MATCH SERVICE: takes match events (goal, assist, card...), encodes them in Protobuf
// and publishes them to the Kafka topic match-events. The message key = match_id, so all events
// of one match go to one partition and are processed strictly in order.
const crypto = require('crypto');
const { createApp, start, handle, HttpError } = require('./lib/http');
const { readQuery, primary } = require('./lib/db');
const { createProducer, TOPICS } = require('./lib/kafka');
const { encodeMatchEvent, decodeMatchEvent, EVENT_TYPES } = require('./lib/codec');
const { log } = require('./lib/log');

const app = createApp();
const producer = createProducer();
let producerReady = false;

async function connectProducer() {
  for (;;) {
    try { await producer.connect(); producerReady = true; log('kafka producer connected'); return; }
    catch (e) { log('kafka not ready, retry in 2s:', e.message); await new Promise((r) => setTimeout(r, 2000)); }
  }
}

producer.on(producer.events.DISCONNECT, () => { producerReady = false; });
producer.on(producer.events.CONNECT, () => { producerReady = true; });

const SEND_TIMEOUT_MS = 5000;
const withTimeout = (promise, ms) => Promise.race([
  promise,
  new Promise((_, reject) => setTimeout(() => reject(new Error(`no ack from Kafka in ${ms} ms`)), ms)),
]);

async function publish(key, value, headers) {
  if (!producerReady) await withTimeout(producer.connect(), SEND_TIMEOUT_MS);
  // We do not keep the HTTP client waiting more than 5 seconds. Note: the message can still arrive later,
  // and the client retries -> duplicate. The idempotent consumer drops it (by eventId).
  const [meta] = await withTimeout(producer.send({
    topic: TOPICS.MATCH_EVENTS,
    acks: -1, // wait for an ack from all in-sync replicas of the partition
    messages: [{ key, value, headers }],
  }), SEND_TIMEOUT_MS);
  return meta; // { partition, baseOffset }
}

app.post('/matches/:id/events', handle(async (req, res) => {
  const matchId = Number(req.params.id);
  const { playerId, type, minute = 0, eventId } = req.body;
  if (!EVENT_TYPES.includes(type)) throw new HttpError(400, `type must be one of: ${EVENT_TYPES.join(', ')}`);

  const { rows } = await readQuery('SELECT id, gameweek_id FROM matches WHERE id = $1', [matchId]);
  if (!rows[0]) throw new HttpError(404, 'Match not found');

  const event = {
    eventId: eventId || crypto.randomUUID(), // the client can send its own id -> a retry is ignored
    matchId,
    gameweekId: rows[0].gameweek_id,
    playerId: Number(playerId),
    type,
    minute: Number(minute),
    occurredAtMs: Date.now(),
    schemaVersion: 1,
  };
  const value = encodeMatchEvent(event);
  try {
    const meta = await publish(String(matchId), value, { 'content-type': 'application/x-protobuf', schema: 'fantasy.MatchEvent/v1' });
    res.status(202).json({ accepted: true, eventId: event.eventId, partition: meta.partition, offset: meta.baseOffset, bytes: value.length });
  } catch (err) {
    // Kafka is down: we honestly return 503; the client can retry with the same eventId.
    throw new HttpError(503, `Kafka is down, try again later: ${err.message}`);
  }
}));

// Final whistle: change the match status (write to primary).
app.post('/matches/:id/finish', handle(async (req, res) => {
  const { rows } = await primary.query(
    `UPDATE matches SET status = 'FINISHED' WHERE id = $1 RETURNING id, home_score, away_score`, [req.params.id]);
  if (!rows[0]) throw new HttpError(404, 'Match not found');
  res.json(rows[0]);
}));

// For the DLQ demo: sends "garbage" bytes to the topic that cannot be decoded.
app.post('/debug/poison', handle(async (req, res) => {
  const meta = await publish(String(req.body.matchId || 1), Buffer.from('this is not protobuf ÿþ'), { 'content-type': 'garbage' });
  res.status(202).json({ sent: 'poison message', partition: meta.partition, offset: meta.baseOffset });
}));

// Format comparison: the same event in JSON and in Protobuf.
app.get('/encoding-demo', (req, res) => {
  const event = {
    eventId: '3f1c2a9e-8d4b-4c1e-9a7f-2b6d5e8c1a04', matchId: 1, gameweekId: 1,
    playerId: 42, type: 'GOAL', minute: 67, occurredAtMs: 1766000000000, schemaVersion: 1,
  };
  const json = Buffer.from(JSON.stringify(event));
  const proto = encodeMatchEvent(event);
  res.json({
    event,
    json: { bytes: json.length, text: json.toString() },
    protobuf: { bytes: proto.length, hex: proto.toString('hex'), decoded: decodeMatchEvent(proto) },
    savedPercent: Math.round((1 - proto.length / json.length) * 100),
  });
});

start(app, Number(process.env.PORT || 3002));
connectProducer();

process.on('SIGTERM', async () => { await producer.disconnect().catch(() => {}); process.exit(0); });
