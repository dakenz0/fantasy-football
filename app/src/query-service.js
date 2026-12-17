// QUERY SERVICE (read API + web page). All reads come from the PostgreSQL REPLICA or from Redis.
// This splits writes and reads (similar to CQRS): read queries do not load the primary.
const path = require('path');
const express = require('express');
const { createApp, start, handle, HttpError } = require('./lib/http');
const { readQuery, primary, replica } = require('./lib/db');
const { redis } = require('./lib/redis');
const { KEY_OVERALL, KEY_USERNAMES, keyGameweek } = require('./lib/leaderboard');

const app = createApp();
app.use(express.static(path.join(__dirname, '../public')));

// Leaderboard: first Redis (O(log N) to write, O(log N + K) to read the top K).
// If Redis is down - the same result with an SQL query on the replica.
app.get('/leaderboard', handle(async (req, res) => {
  const gw = req.query.gw ? Number(req.query.gw) : null;
  const limit = Math.min(Number(req.query.limit || 20), 100);
  try {
    const key = gw ? keyGameweek(gw) : KEY_OVERALL;
    const flat = await redis.zrevrange(key, 0, limit - 1, 'WITHSCORES');
    const ids = flat.filter((_, i) => i % 2 === 0);
    const usernames = ids.length ? await redis.hmget(KEY_USERNAMES, ...ids) : [];
    const rows = ids.map((id, i) => ({ rank: i + 1, teamId: Number(id), username: usernames[i], points: Number(flat[i * 2 + 1]) }));
    return res.json({ source: 'redis', gameweek: gw, rows });
  } catch (err) {
    const sql = gw
      ? `SELECT RANK() OVER (ORDER BY g.points DESC)::int AS rank, t.id AS "teamId", u.username, g.points
           FROM team_gameweek_points g
           JOIN fantasy_teams t ON t.id = g.team_id
           JOIN users u ON u.id = t.user_id
          WHERE g.gameweek_id = $1 ORDER BY g.points DESC LIMIT $2`
      : `SELECT RANK() OVER (ORDER BY t.total_points DESC)::int AS rank, t.id AS "teamId", u.username, t.total_points AS points
           FROM fantasy_teams t JOIN users u ON u.id = t.user_id
          ORDER BY t.total_points DESC LIMIT $1`;
    const { rows, source } = await readQuery(sql, gw ? [gw, limit] : [limit]);
    return res.json({ source: `${source} (Redis is down: ${err.message})`, gameweek: gw, rows });
  }
}));

// A team with its squad. ?minLsn=... -> read-your-writes (see lib/db.js).
app.get('/teams/:id', handle(async (req, res) => {
  const { rows, source } = await readQuery(
    `SELECT t.id, t.name, u.username, t.budget, t.total_points,
            COALESCE(json_agg(json_build_object(
              'id', p.id, 'name', p.full_name, 'position', p.position, 'club', c.short_name,
              'price', s.purchase_price) ORDER BY p.position, p.id) FILTER (WHERE p.id IS NOT NULL), '[]') AS squad
       FROM fantasy_teams t
       JOIN users u ON u.id = t.user_id
       LEFT JOIN squad_players s ON s.team_id = t.id
       LEFT JOIN players p ON p.id = s.player_id
       LEFT JOIN clubs c ON c.id = p.club_id
      WHERE t.id = $1
      GROUP BY t.id, u.username`, [req.params.id], req.query.minLsn || null);
  if (!rows[0]) throw new HttpError(404, 'Team not found');
  res.json({ source, team: rows[0] });
}));

// Player search: normal columns + the document part (JSONB attrs, GIN index).
// Example: /players?position=MID&maxPrice=80&nationality=Brazil
app.get('/players', handle(async (req, res) => {
  const where = [], params = [];
  if (req.query.position) { params.push(req.query.position); where.push(`p.position = $${params.length}`); }
  if (req.query.club) { params.push(req.query.club); where.push(`c.short_name = $${params.length}`); }
  if (req.query.maxPrice) { params.push(Number(req.query.maxPrice)); where.push(`p.price <= $${params.length}`); }
  if (req.query.nationality) {
    params.push(JSON.stringify({ nationality: req.query.nationality }));
    where.push(`p.attrs @> $${params.length}::jsonb`); // the "contains" operator uses the GIN index
  }
  const { rows, source } = await readQuery(
    `SELECT p.id, p.full_name AS name, p.position, c.id AS "clubId", c.short_name AS club, p.price, p.attrs
       FROM players p JOIN clubs c ON c.id = p.club_id
      ${where.length ? 'WHERE ' + where.join(' AND ') : ''}
      ORDER BY p.price DESC, p.id`, params);
  res.json({ source, count: rows.length, rows });
}));

// Top players of a gameweek: aggregation + window function. Because of partitioning,
// PostgreSQL reads only the partition of that gameweek (partition pruning).
app.get('/players/top', handle(async (req, res) => {
  const gw = Number(req.query.gw || 1);
  const { rows, source } = await readQuery(
    `SELECT RANK() OVER (ORDER BY SUM(pp.points) DESC)::int AS rank,
            p.id, p.full_name AS name, p.position, c.short_name AS club,
            SUM(pp.points)::int AS points,
            COUNT(*) FILTER (WHERE pp.event_type = 'GOAL')::int AS goals
       FROM player_points pp
       JOIN players p ON p.id = pp.player_id
       JOIN clubs c ON c.id = p.club_id
      WHERE pp.gameweek_id = $1
      GROUP BY p.id, c.short_name
      ORDER BY points DESC
      LIMIT 10`, [gw]);
  res.json({ source, gameweek: gw, rows });
}));

app.get('/matches', handle(async (req, res) => {
  const { rows, source } = await readQuery(
    `SELECT m.id, m.gameweek_id AS gameweek, h.short_name AS home, a.short_name AS away,
            m.home_score, m.away_score, m.status, h.id AS "homeClubId", a.id AS "awayClubId"
       FROM matches m JOIN clubs h ON h.id = m.home_club_id JOIN clubs a ON a.id = m.away_club_id
      ORDER BY m.gameweek_id, m.id`);
  res.json({ source, rows });
}));

// Feed. Without params - the latest events from Redis (the feed list, notification-service writes it).
// ?gw=N - events of one gameweek from the replica: Redis keeps only the last 50 items and no gameweek number,
// and player_points is partitioned by gameweek (partition pruning). Text format is the same as in notification-service.
const FEED_ICONS = { GOAL: '⚽', ASSIST: '🅰️', YELLOW_CARD: '🟨', RED_CARD: '🟥', CLEAN_SHEET: '🧤' };
app.get('/feed', handle(async (req, res) => {
  if (req.query.gw) {
    const gw = Number(req.query.gw);
    if (!Number.isInteger(gw) || gw < 1) throw new HttpError(400, 'gw must be a gameweek number');
    const { rows, source } = await readQuery(
      `SELECT pp.created_at AS at, pp.event_type, pp.minute, pp.match_id, p.full_name
         FROM player_points pp JOIN players p ON p.id = pp.player_id
        WHERE pp.gameweek_id = $1 AND pp.event_type <> 'APPEARANCE'
        ORDER BY pp.created_at DESC, pp.minute DESC
        LIMIT 30`, [gw]);
    const items = rows.map((r) => ({
      at: r.at,
      text: `${FEED_ICONS[r.event_type] || ''} ${r.minute}' ${r.event_type} - ${r.full_name} (match ${r.match_id})`,
    }));
    return res.json({ source: `${source} (player_points, gameweek ${gw})`, gameweek: gw, items });
  }
  try {
    const items = await redis.lrange('feed', 0, 29);
    res.json({ source: 'redis', items: items.map((s) => JSON.parse(s)) });
  } catch (err) {
    res.json({ source: `Redis is down: ${err.message}`, items: [] });
  }
}));

// Replication status: the primary shows how far the replica is behind in WAL,
// the replica shows the time of the last applied transaction.
app.get('/system/replication', handle(async (req, res) => {
  const result = {};
  try {
    result.primary = (await primary.query(
      `SELECT application_name, client_addr::text, state, sync_state,
              sent_lsn::text, replay_lsn::text,
              pg_wal_lsn_diff(sent_lsn, replay_lsn)::int AS lag_bytes,
              COALESCE(EXTRACT(EPOCH FROM replay_lag) * 1000, 0)::int AS replay_lag_ms
         FROM pg_stat_replication`)).rows;
  } catch (e) { result.primary = { error: e.message }; }
  try {
    result.replica = (await replica.query(
      `SELECT pg_is_in_recovery() AS in_recovery,
              pg_last_wal_replay_lsn()::text AS replay_lsn,
              CASE WHEN pg_last_wal_receive_lsn() = pg_last_wal_replay_lsn() THEN 0
                   ELSE EXTRACT(EPOCH FROM now() - pg_last_xact_replay_timestamp()) * 1000 END::int AS lag_ms`)).rows[0];
  } catch (e) { result.replica = { error: e.message }; }
  res.json(result);
}));

// Query plan: shows partition pruning and index use.
app.get('/system/explain', handle(async (req, res) => {
  const gw = Number(req.query.gw || 1);
  const { rows } = await replica.query(
    `EXPLAIN SELECT player_id, SUM(points) FROM player_points WHERE gameweek_id = ${gw} GROUP BY player_id`);
  res.type('text/plain').send(rows.map((r) => r['QUERY PLAN']).join('\n'));
}));

start(app, Number(process.env.PORT || 3000));
