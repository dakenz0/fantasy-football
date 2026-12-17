// Leaderboard in Redis (sorted set). This is DERIVED data: the source of truth is PostgreSQL,
// so we can always rebuild Redis from the database.
const { redis } = require('./redis');
const { primary } = require('./db');

const KEY_OVERALL = 'lb:overall';
const keyGameweek = (gw) => `lb:gw:${gw}`;
// The leaderboard shows the team owner's nickname (users.username): team id -> username.
const KEY_USERNAMES = 'team:usernames';

// We write ABSOLUTE values (ZADD), not increments (ZINCRBY), so writing twice is safe.
async function writeScores({ teams = [], gameweekPoints = [], gameweekId }) {
  const pipe = redis.pipeline();
  for (const t of teams) {
    pipe.zadd(KEY_OVERALL, t.total_points, String(t.id));
    pipe.hset(KEY_USERNAMES, String(t.id), t.username);
  }
  for (const g of gameweekPoints) pipe.zadd(keyGameweek(gameweekId), g.points, String(g.team_id));
  await pipe.exec();
}

async function rebuildFromDatabase() {
  const teams = (await primary.query(
    'SELECT t.id, u.username, t.total_points FROM fantasy_teams t JOIN users u ON u.id = t.user_id')).rows;
  const gws = (await primary.query('SELECT team_id, gameweek_id, points FROM team_gameweek_points')).rows;
  const pipe = redis.multi();
  pipe.del(KEY_OVERALL);
  for (const t of teams) {
    pipe.zadd(KEY_OVERALL, t.total_points, String(t.id));
    pipe.hset(KEY_USERNAMES, String(t.id), t.username);
  }
  const gwIds = [...new Set(gws.map((g) => g.gameweek_id))];
  for (const gw of gwIds) pipe.del(keyGameweek(gw));
  for (const g of gws) pipe.zadd(keyGameweek(g.gameweek_id), g.points, String(g.team_id));
  await pipe.exec();
  return { teams: teams.length, gameweekRows: gws.length };
}

module.exports = { KEY_OVERALL, KEY_USERNAMES, keyGameweek, writeScores, rebuildFromDatabase };
