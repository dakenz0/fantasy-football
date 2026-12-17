// Creates demo users and builds their squads THROUGH the team-service API
// (so it goes through all business rules and transactions). Running it again breaks nothing.
const api = require('./api');

// [user nickname (shown in the leaderboard and feed), fantasy team name]
const USERS = [
  ['daulet_10', 'Daulet FC'], ['aruzhan.s', 'Steppe Stars'], ['timur_kz', 'Timur United'],
  ['dana.k', 'Dana Dynamo'], ['nurik07', 'Nomad XI'], ['madi_99', 'Madina Rovers'],
];
const NEED = { GK: 1, DEF: 4, MID: 4, FWD: 2 };

// mulberry32: a simple deterministic pseudo-random number generator.
function rng(seed) {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

async function waitFor(fn, what) {
  for (let i = 0; i < 60; i++) {
    try { if (await fn()) return; } catch (_) { /* service is still starting */ }
    await new Promise((r) => setTimeout(r, 2000));
  }
  throw new Error(`${what} did not start`);
}

async function main() {
  await waitFor(async () => (await api.team('GET', '/health')).ok, 'team-service');
  await waitFor(async () => (await api.query('GET', '/players')).data.count > 0, 'query-service');
  const players = (await api.query('GET', '/players')).data.rows;

  for (const [index, [username, teamName]] of USERS.entries()) {
    const created = await api.team('POST', '/users', { username, teamName });
    if (created.status === 409) { console.log(`${username}: already exists, skipping`); continue; }
    if (!created.ok) throw new Error(JSON.stringify(created.data));
    const teamId = created.data.team.id;

    const random = rng(index + 7);
    const shuffled = [...players].sort(() => random() - 0.5);
    const count = { GK: 0, DEF: 0, MID: 0, FWD: 0 }, perClub = {};
    let budget = created.data.team.budget, bought = 0;
    for (const p of shuffled) {
      if (count[p.position] >= NEED[p.position] || (perClub[p.clubId] || 0) >= 3) continue;
      const left = Object.entries(NEED).reduce((s, [pos, n]) => s + n - count[pos], 0) - 1;
      if (budget - p.price < left * 45) continue; // keep money for the other players
      const r = await api.team('POST', `/teams/${teamId}/players`, { playerId: p.id });
      if (!r.ok) continue;
      count[p.position]++; perClub[p.clubId] = (perClub[p.clubId] || 0) + 1; budget = r.data.budget; bought++;
      if (bought === 11) break;
    }
    console.log(`${username} (${teamName}): ${bought} players, budget left ${(budget / 10).toFixed(1)}M`);
  }
}

main().catch((e) => { console.error(e.message); process.exit(1); });
