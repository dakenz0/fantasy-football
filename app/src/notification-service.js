// NOTIFICATION SERVICE: the second consumer group. It reads THE SAME match-events as scoring-service
// (each group has its own offsets - the publish/subscribe model), plus team-events from the outbox.
// It builds the event feed for the UI in Redis (the feed list).
const { kafka, TOPICS } = require('./lib/kafka');
const { readQuery } = require('./lib/db');
const { decodeMatchEvent } = require('./lib/codec');
const { redis } = require('./lib/redis');
const { log } = require('./lib/log');

const consumer = kafka.consumer({ groupId: 'notification-service' });
const playerNames = new Map();

const ICONS = { GOAL: '⚽', ASSIST: '🅰️', YELLOW_CARD: '🟨', RED_CARD: '🟥', CLEAN_SHEET: '🧤', APPEARANCE: '👟' };

async function playerName(id) {
  if (!playerNames.has(id)) {
    const { rows } = await readQuery('SELECT full_name FROM players WHERE id = $1', [id]);
    playerNames.set(id, rows[0]?.full_name || `#${id}`);
  }
  return playerNames.get(id);
}

async function toFeedItem(topic, message) {
  if (topic === TOPICS.MATCH_EVENTS) {
    const e = decodeMatchEvent(message.value);
    if (e.type === 'APPEARANCE') return null; // do not fill the feed with appearances
    return { id: e.eventId, text: `${ICONS[e.type] || ''} ${e.minute}' ${e.type} - ${await playerName(e.playerId)} (match ${e.matchId})` };
  }
  const e = JSON.parse(message.value.toString());
  // The feed shows the user's nickname. Old events in Kafka may have no username -> use the team name.
  if (e.type === 'TEAM_CREATED') {
    return { id: `outbox-${e.outboxId}`, text: `🆕 New user ${e.payload.username || `"${e.payload.teamName}"`}` };
  }
  if (e.type === 'TRANSFER_COMPLETED') {
    const p = e.payload;
    const who = p.username || `"${p.teamName}"`;
    const text = p.playerIn
      ? `🔁 ${who}: bought ${p.playerIn.name} for ${(p.playerIn.price / 10).toFixed(1)}M`
      : `🔁 ${who}: sold player #${p.playerOut.id}`;
    return { id: `outbox-${e.outboxId}`, text };
  }
  return null;
}

async function main() {
  await consumer.connect();
  // If KafkaJS gives up after a crash, it does NOT restart the consumer, but the process stays alive.
  // Exit instead: Docker restarts the service (restart: unless-stopped), and it joins the group again.
  consumer.on(consumer.events.CRASH, ({ payload }) => {
    if (!payload.restart) { log('consumer crashed and will not restart, exiting:', payload.error.message); process.exit(1); }
  });
  await consumer.subscribe({ topics: [TOPICS.MATCH_EVENTS, TOPICS.TEAM_EVENTS], fromBeginning: true });
  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      let item;
      try { item = await toFeedItem(topic, message); }
      catch (e) { log(`skip undecodable message ${topic}#${message.offset}: ${e.message}`); return; }
      if (!item) return;
      // Deduplication in Redis: SET NX returns null if we have already seen this id.
      const first = await redis.set(`seen:${item.id}`, '1', 'EX', 86400, 'NX');
      if (!first) return;
      await redis.multi()
        .lpush('feed', JSON.stringify({ at: new Date().toISOString(), text: item.text }))
        .ltrim('feed', 0, 49)
        .exec();
    },
  });
  log('notification consumer started');
}

main().catch((e) => { log('fatal:', e.message); process.exit(1); });
process.on('SIGTERM', async () => { await consumer.disconnect().catch(() => {}); process.exit(0); });
