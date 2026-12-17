// Race test: 12 PARALLEL purchases for one team, in three modes.
// A squad can have at most 2 forwards and 4 midfielders, budget 100.0M.
// Expected: lock and serializable keep the invariants, unsafe breaks them (lost update).
//   node scripts/concurrency-test.js            -> all three modes
//   node scripts/concurrency-test.js unsafe     -> one mode
const api = require('./api');

async function runMode(mode, players) {
  const username = `race_${mode}_${Date.now()}`;
  const created = await api.team('POST', '/users', { username, teamName: `Race ${mode}` });
  const teamId = created.data.team.id;

  const started = Date.now();
  const results = await Promise.all(players.map((p) => api.team('POST', `/teams/${teamId}/players`, { playerId: p.id, mode })));
  const ms = Date.now() - started;
  const ok = results.filter((r) => r.ok);
  const retries = ok.reduce((s, r) => s + r.data.attempts - 1, 0);
  const audit = (await api.team('GET', `/teams/${teamId}/audit`)).data;

  console.log(`\n=== mode=${mode}: ${players.length} parallel purchases in ${ms} ms ===`);
  console.log(`succeeded: ${ok.length}, rejected: ${results.length - ok.length}${mode === 'serializable' ? `, transaction retries: ${retries}` : ''}`);
  console.log(`in DB: squad ${audit.squad_size}, FWD ${audit.forwards}, MID ${audit.midfielders}, budget ${audit.budget}, spent ${audit.spent}`);
  console.log(audit.consistent ? '✅ invariants OK' : `❌ BROKEN: ${audit.violations.join('; ')}`);
}

async function main() {
  const all = (await api.query('GET', '/players')).data.rows; // sorted by price (most expensive first)
  const players = [
    ...all.filter((p) => p.position === 'FWD').slice(0, 6),
    ...all.filter((p) => p.position === 'MID').slice(0, 6),
  ];
  const modes = process.argv[2] ? [process.argv[2]] : ['unsafe', 'lock', 'serializable'];
  for (const mode of modes) await runMode(mode, players);
}

main().catch((e) => { console.error(e.message); process.exit(1); });
