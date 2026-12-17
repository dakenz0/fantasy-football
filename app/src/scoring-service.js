// SCORING SERVICE: consumer in group "scoring-service" for the match-events topic.
// For each event: decode Protobuf -> in ONE transaction save the player's points
// (table player_points, partitioned by gameweek) and add them to every fantasy team
// that has this player -> update the leaderboard in Redis.
//
// Delivery: Kafka gives at-least-once (after a crash a message can come again),
// and the processed_events table makes processing idempotent => effect is "exactly once".
const { kafka, TOPICS, createProducer } = require('./lib/kafka');
const { withTransaction } = require('./lib/db');
const { decodeMatchEvent } = require('./lib/codec');
const { pointsFor, RULES } = require('./lib/scoring-rules');
const { writeScores, rebuildFromDatabase } = require('./lib/leaderboard');
const { redis } = require('./lib/redis');
const { log, sleep } = require('./lib/log');

const CONSUMER = 'scoring-service';
const MAX_ATTEMPTS = 8;
const KNOWN_TYPES = new Set(Object.keys(RULES)); // a new type from a future schema version -> DLQ

// An error that a retry cannot fix (broken message, unknown player) -> straight to the DLQ.
class PermanentError extends Error {}

const consumer = kafka.consumer({ groupId: CONSUMER, sessionTimeout: 15000, heartbeatInterval: 3000 });
const dlqProducer = createProducer();

async function scoreEvent(event) {
  if (!event.eventId || !event.playerId || !KNOWN_TYPES.has(event.type)) {
    throw new PermanentError(`invalid event (eventId/playerId/type=${event.type})`);
  }
  return withTransaction(async (client) => {
    // 1. Idempotence: if the event is already processed, the PK does not let us insert it again.
    const fresh = await client.query(
      'INSERT INTO processed_events (consumer, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING',
      [CONSUMER, event.eventId]);
    if (fresh.rowCount === 0) return { duplicate: true };

    const { rows: [player] } = await client.query(
      'SELECT id, full_name, position, club_id FROM players WHERE id = $1', [event.playerId]);
    if (!player) throw new PermanentError(`unknown player ${event.playerId}`);
    const points = pointsFor(event.type, player.position);

    // 2. Save the event -> partitioned table (the partition is chosen by gameweek_id).
    await client.query(
      `INSERT INTO player_points (gameweek_id, event_id, match_id, player_id, event_type, minute, points)
       VALUES ($1, $2, $3, $4, $5, $6, $7)`,
      [event.gameweekId, event.eventId, event.matchId, player.id, event.type, event.minute, points]);

    // Match score: a goal goes to the side whose club the scorer plays for.
    const goal = event.type === 'GOAL';
    await client.query(
      `UPDATE matches SET status = CASE WHEN status = 'SCHEDULED' THEN 'LIVE' ELSE status END,
              home_score = home_score + ($3 AND home_club_id = $2)::int,
              away_score = away_score + ($3 AND away_club_id = $2)::int
        WHERE id = $1`, [event.matchId, player.club_id, goal]);

    // 3. Lock the owner teams in one fixed order (ORDER BY id). This prevents deadlocks
    //    when events from different partitions are processed in parallel.
    await client.query(
      `SELECT t.id FROM fantasy_teams t JOIN squad_players s ON s.team_id = t.id
        WHERE s.player_id = $1 ORDER BY t.id FOR UPDATE OF t`, [player.id]);
    const teams = await client.query(
      `UPDATE fantasy_teams t SET total_points = t.total_points + $2
         FROM squad_players s
        WHERE s.team_id = t.id AND s.player_id = $1
       RETURNING t.id, t.total_points,
                 (SELECT u.username FROM users u WHERE u.id = t.user_id) AS username`, [player.id, points]);
    const gameweekPoints = await client.query(
      `INSERT INTO team_gameweek_points (team_id, gameweek_id, points)
       SELECT s.team_id, $2, $3 FROM squad_players s WHERE s.player_id = $1
       ON CONFLICT (team_id, gameweek_id) DO UPDATE SET points = team_gameweek_points.points + EXCLUDED.points
       RETURNING team_id, points`, [player.id, event.gameweekId, points]);

    return { player, points, teams: teams.rows, gameweekPoints: gameweekPoints.rows };
  });
}

async function sendToDlq(message, partition, error, attempts) {
  await dlqProducer.send({
    topic: TOPICS.MATCH_EVENTS_DLQ,
    acks: -1, // all in-sync replicas, like the other producers
    messages: [{
      key: message.key,
      value: message.value, // the original bytes, not changed
      headers: {
        ...message.headers,
        'x-error': String(error.message).slice(0, 500),
        'x-attempts': String(attempts),
        'x-original-partition': String(partition),
        'x-original-offset': String(message.offset),
      },
    }],
  });
  log(`DLQ <- partition ${partition} offset ${message.offset}: ${error.message}`);
}

async function handleMessage({ partition, message, heartbeat }) {
  for (let attempt = 1; ; attempt++) {
    try {
      let event;
      try { event = decodeMatchEvent(message.value); }
      catch (e) { throw new PermanentError(`cannot decode protobuf: ${e.message}`); }

      const result = await scoreEvent(event);
      if (result.duplicate) {
        log(`p${partition}#${message.offset} event ${event.eventId.slice(0, 8)} already processed -> skip (idempotence)`);
        return;
      }
      log(`p${partition}#${message.offset} match ${event.matchId} ${event.minute}' ${event.type} ${result.player.full_name}: ` +
          `${result.points > 0 ? '+' : ''}${result.points} pts -> ${result.teams.length} team(s)`);

      // Redis is updated AFTER commit. If Redis is down, it is OK: the data is in PostgreSQL,
      // and the leaderboard is rebuilt when Redis reconnects (see 'ready' below).
      await writeScores({ teams: result.teams, gameweekPoints: result.gameweekPoints, gameweekId: event.gameweekId })
        .catch((e) => log('redis update skipped:', e.message));
      return;
    } catch (err) {
      if (err instanceof PermanentError) {
        await sendToDlq(message, partition, err, attempt);
        return; // the offset is committed, so the partition does not get stuck
      }
      if (attempt >= MAX_ATTEMPTS) {
        // A temporary error (DB is down) did not go away. We do NOT send to the DLQ: the message is fine.
        // We throw: KafkaJS does not commit the offset and restarts the consumer -> the message comes again.
        log(`temporary error after ${MAX_ATTEMPTS} attempts, restarting consumer: ${err.message}`);
        throw err;
      }
      const delay = Math.min(200 * 2 ** attempt, 10000);
      log(`error (attempt ${attempt}/${MAX_ATTEMPTS}), retry in ${delay}ms: ${err.message}`);
      await heartbeat(); // tell the broker we are alive, or it removes us from the group
      await sleep(delay);
    }
  }
}

// Redis is a cache. On (re)connect and once a minute we sync it with PostgreSQL (anti-entropy).
async function reconcile(reason) {
  try {
    const r = await rebuildFromDatabase();
    log(`leaderboard rebuilt from PostgreSQL (${reason}): ${r.teams} teams`);
  } catch (e) { log('leaderboard rebuild failed:', e.message); }
}
redis.on('ready', () => reconcile('redis connected'));
setInterval(() => reconcile('periodic'), 60000).unref();

async function main() {
  await dlqProducer.connect();
  await consumer.connect();
  consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => {
    log(`joined group, assigned partitions: ${JSON.stringify(payload.memberAssignment)}`);
  });
  // If KafkaJS gives up after a crash, it does NOT restart the consumer, but the process stays alive.
  // Exit instead: Docker restarts the service (restart: unless-stopped), and it joins the group again.
  consumer.on(consumer.events.CRASH, ({ payload }) => {
    if (!payload.restart) { log('consumer crashed and will not restart, exiting:', payload.error.message); process.exit(1); }
  });
  await consumer.subscribe({ topic: TOPICS.MATCH_EVENTS, fromBeginning: true });
  await consumer.run({
    partitionsConsumedConcurrently: 3, // partitions run in parallel; inside one partition - in order
    eachMessage: handleMessage,
  });
}

main().catch((e) => { log('fatal:', e.message); process.exit(1); }); // Docker restarts it (restart: unless-stopped)

const shutdown = async () => { await consumer.disconnect().catch(() => {}); process.exit(0); };
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
