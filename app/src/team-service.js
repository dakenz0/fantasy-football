// TEAM SERVICE: sign-up, buy/sell players, transfers.
// The main transaction of the project: a transfer that checks the budget and the squad rules.
// All writes go to the PostgreSQL primary. Events for other services go to the outbox table
// in THE SAME transaction (transactional outbox). Then outbox-relay publishes them to Kafka.
const { withTransaction, currentLsn, primary } = require('./lib/db');
const { createApp, start, handle, HttpError } = require('./lib/http');
const { SQUAD_RULES } = require('./lib/scoring-rules');
const { log, sleep } = require('./lib/log');

const app = createApp();

// Fake "slow" business logic between the read and the write: it makes the race easy to see in the demo.
const SIMULATED_WORK_MS = Number(process.env.SIMULATED_WORK_MS || 30);

function addOutboxEvent(client, teamId, eventType, payload) {
  return client.query(
    `INSERT INTO outbox (aggregate_type, aggregate_id, event_type, payload)
     VALUES ('team', $1, $2, $3)`,
    [String(teamId), eventType, payload]);
}

// Check the squad rules after a change. Throws HttpError(409) if a rule is broken.
function checkSquadRules(squad, budget) {
  if (budget < 0) throw new HttpError(409, `Not enough budget (short by ${(-budget / 10).toFixed(1)}M)`);
  if (squad.length > SQUAD_RULES.MAX_PLAYERS) throw new HttpError(409, `A squad can have at most ${SQUAD_RULES.MAX_PLAYERS} players`);
  const byPosition = {}, byClub = {};
  for (const p of squad) {
    byPosition[p.position] = (byPosition[p.position] || 0) + 1;
    byClub[p.club_id] = (byClub[p.club_id] || 0) + 1;
  }
  for (const [pos, max] of Object.entries(SQUAD_RULES.MAX_BY_POSITION)) {
    if ((byPosition[pos] || 0) > max) throw new HttpError(409, `Position limit for ${pos}: at most ${max}`);
  }
  if (Object.values(byClub).some((n) => n > SQUAD_RULES.MAX_PER_CLUB)) {
    throw new HttpError(409, `At most ${SQUAD_RULES.MAX_PER_CLUB} players from one club`);
  }
}

async function loadTeam(client, teamId, lock) {
  // FOR UPDATE = exclusive lock on the team row until the end of the transaction.
  // Two parallel transfers for one team wait in a queue (pessimistic locking).
  // FOR UPDATE OF t: we lock only the team row, not the user row (we read it only for the nickname).
  const { rows } = await client.query(
    `SELECT t.id, t.name, t.budget, u.username
       FROM fantasy_teams t JOIN users u ON u.id = t.user_id
      WHERE t.id = $1 ${lock ? 'FOR UPDATE OF t' : ''}`, [teamId]);
  if (!rows[0]) throw new HttpError(404, 'Team not found');
  return rows[0];
}

async function loadSquad(client, teamId) {
  const { rows } = await client.query(
    `SELECT p.id, p.position, p.club_id, s.purchase_price
       FROM squad_players s JOIN players p ON p.id = s.player_id
      WHERE s.team_id = $1`, [teamId]);
  return rows;
}

async function loadPlayer(client, playerId) {
  const { rows } = await client.query(
    'SELECT id, full_name, position, club_id, price FROM players WHERE id = $1', [playerId]);
  if (!rows[0]) throw new HttpError(404, `Player ${playerId} not found`);
  return rows[0];
}

// Shared transfer logic: playerOutId and/or playerInId (buy = only in, sell = only out).
async function applyTransfer(client, { teamId, playerOutId, playerInId, mode }) {
  const team = await loadTeam(client, teamId, mode === 'lock');
  let squad = await loadSquad(client, teamId);
  let budget = team.budget;
  let playerOut = null, playerIn = null;

  if (playerOutId) {
    playerOut = squad.find((p) => p.id === Number(playerOutId));
    if (!playerOut) throw new HttpError(409, `Player ${playerOutId} is not in the squad`);
    squad = squad.filter((p) => p.id !== playerOut.id);
    budget += playerOut.purchase_price; // sell at the purchase price
  }
  if (playerInId) {
    playerIn = await loadPlayer(client, playerInId);
    if (squad.some((p) => p.id === playerIn.id)) throw new HttpError(409, 'Player is already in the squad');
    squad.push(playerIn);
    budget -= playerIn.price;
  }
  checkSquadRules(squad, budget);
  await sleep(SIMULATED_WORK_MS);

  // In unsafe mode we write a budget that the app computed from an old read -> lost update.
  // In the safe modes it is the same value, but the row is locked (lock)
  // or SERIALIZABLE catches the conflict.
  await client.query('UPDATE fantasy_teams SET budget = $2 WHERE id = $1', [teamId, budget]);
  if (playerOut) await client.query('DELETE FROM squad_players WHERE team_id = $1 AND player_id = $2', [teamId, playerOut.id]);
  if (playerIn) {
    await client.query('INSERT INTO squad_players (team_id, player_id, purchase_price) VALUES ($1, $2, $3)',
      [teamId, playerIn.id, playerIn.price]);
  }
  await client.query(
    `INSERT INTO transfers (team_id, player_in, player_out, price_in, price_out)
     VALUES ($1, $2, $3, $4, $5)`,
    [teamId, playerIn?.id ?? null, playerOut?.id ?? null, playerIn?.price ?? null, playerOut?.purchase_price ?? null]);
  await addOutboxEvent(client, teamId, 'TRANSFER_COMPLETED', {
    teamId: Number(teamId), teamName: team.name, username: team.username,
    playerIn: playerIn && { id: playerIn.id, name: playerIn.full_name, price: playerIn.price },
    playerOut: playerOut && { id: playerOut.id },
    budgetAfter: budget,
  });
  return { teamId: Number(teamId), budget, squadSize: squad.length };
}

// Concurrency control modes (for the demo):
//  lock         - READ COMMITTED + SELECT ... FOR UPDATE (default)
//  serializable - SERIALIZABLE without locks; on a conflict (40001) we retry the transaction
//  unsafe       - READ COMMITTED without locks: shows the lost update anomaly
async function runTransfer(params) {
  const mode = params.mode || 'lock';
  if (!['lock', 'serializable', 'unsafe'].includes(mode)) throw new HttpError(400, 'mode: lock | serializable | unsafe');
  const isolation = mode === 'serializable' ? 'SERIALIZABLE' : 'READ COMMITTED';
  for (let attempt = 1; ; attempt++) {
    try {
      const result = await withTransaction((client) => applyTransfer(client, { ...params, mode }), isolation);
      return { ...result, mode, attempts: attempt, lsn: await currentLsn() };
    } catch (err) {
      const retryable = err.code === '40001' || err.code === '40P01'; // serialization failure / deadlock
      if (err.code === '23505') throw new HttpError(409, 'Player is already in the squad (unique violation)');
      if (err.code === '23514') throw new HttpError(409, 'CHECK constraint failed (budget < 0)');
      if (!retryable || attempt >= 25) throw err;
      await sleep(10 + Math.random() * 40 * attempt); // exponential backoff with jitter
    }
  }
}

app.post('/users', handle(async (req, res) => {
  const { username, teamName } = req.body;
  if (!username || !teamName) throw new HttpError(400, 'username and teamName are required');
  const result = await withTransaction(async (client) => {
    const user = await client.query('INSERT INTO users (username) VALUES ($1) RETURNING id', [username]);
    const team = await client.query(
      'INSERT INTO fantasy_teams (user_id, name, budget) VALUES ($1, $2, $3) RETURNING id, name, budget',
      [user.rows[0].id, teamName, SQUAD_RULES.START_BUDGET]);
    await addOutboxEvent(client, team.rows[0].id, 'TEAM_CREATED', { teamId: team.rows[0].id, teamName, username });
    return { userId: user.rows[0].id, team: team.rows[0] };
  }).catch((err) => {
    if (err.code === '23505') throw new HttpError(409, 'This username already exists');
    throw err;
  });
  res.status(201).json({ ...result, lsn: await currentLsn() });
}));

// Buy a player
app.post('/teams/:id/players', handle(async (req, res) => {
  res.status(201).json(await runTransfer({ teamId: req.params.id, playerInId: req.body.playerId, mode: req.body.mode }));
}));

// Sell a player
app.delete('/teams/:id/players/:playerId', handle(async (req, res) => {
  res.json(await runTransfer({ teamId: req.params.id, playerOutId: req.params.playerId, mode: req.query.mode }));
}));

// Transfer: sell one player and buy another atomically (both steps or none)
app.post('/teams/:id/transfers', handle(async (req, res) => {
  const { playerOut, playerIn, mode } = req.body;
  if (!playerOut || !playerIn) throw new HttpError(400, 'playerOut and playerIn are required');
  res.json(await runTransfer({ teamId: req.params.id, playerOutId: playerOut, playerInId: playerIn, mode }));
}));

// Check the team invariants (read from primary). The race test uses it.
app.get('/teams/:id/audit', handle(async (req, res) => {
  const { rows } = await primary.query(
    `SELECT t.budget,
            COALESCE(SUM(s.purchase_price), 0)::int AS spent,
            COUNT(s.player_id)::int AS squad_size,
            COUNT(*) FILTER (WHERE p.position = 'FWD')::int AS forwards,
            COUNT(*) FILTER (WHERE p.position = 'MID')::int AS midfielders,
            COALESCE(MAX(c.cnt), 0)::int AS max_from_one_club
       FROM fantasy_teams t
       LEFT JOIN squad_players s ON s.team_id = t.id
       LEFT JOIN players p ON p.id = s.player_id
       LEFT JOIN LATERAL (SELECT COUNT(*) AS cnt FROM squad_players s2 JOIN players p2 ON p2.id = s2.player_id
                           WHERE s2.team_id = t.id AND p2.club_id = p.club_id) c ON true
      WHERE t.id = $1
      GROUP BY t.id`, [req.params.id]);
  if (!rows[0]) throw new HttpError(404, 'Team not found');
  const a = rows[0];
  const violations = [];
  if (a.budget !== SQUAD_RULES.START_BUDGET - a.spent) violations.push(`budget ${a.budget} != ${SQUAD_RULES.START_BUDGET} - spent ${a.spent} (lost update)`);
  if (a.squad_size > SQUAD_RULES.MAX_PLAYERS) violations.push(`squad size ${a.squad_size} > ${SQUAD_RULES.MAX_PLAYERS}`);
  if (a.forwards > SQUAD_RULES.MAX_BY_POSITION.FWD) violations.push(`forwards ${a.forwards} > ${SQUAD_RULES.MAX_BY_POSITION.FWD}`);
  if (a.midfielders > SQUAD_RULES.MAX_BY_POSITION.MID) violations.push(`midfielders ${a.midfielders} > ${SQUAD_RULES.MAX_BY_POSITION.MID}`);
  if (a.max_from_one_club > SQUAD_RULES.MAX_PER_CLUB) violations.push(`from one club ${a.max_from_one_club} > ${SQUAD_RULES.MAX_PER_CLUB}`);
  res.json({ ...a, consistent: violations.length === 0, violations });
}));

start(app, Number(process.env.PORT || 3001));
log(`SIMULATED_WORK_MS=${SIMULATED_WORK_MS}`);
