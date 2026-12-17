// Match simulation: sends events to match-service, which publishes them to Kafka.
//   node scripts/simulate-match.js 1        -> match 1
//   node scripts/simulate-match.js gw 1     -> all matches of gameweek 1 IN PARALLEL (you see different partitions)
//   DELAY_MS=200 node scripts/simulate-match.js gw 2
const api = require('./api');

const DELAY_MS = Number(process.env.DELAY_MS || 500);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const pick = (arr, rnd) => arr[Math.floor(rnd() * arr.length)];
// mulberry32: a simple deterministic pseudo-random number generator.
function rng(seed) {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

async function send(match, playerId, type, minute) {
  const r = await api.match('POST', `/matches/${match.id}/events`, { playerId, type, minute });
  const tag = `${match.home}-${match.away}`;
  if (!r.ok) console.log(`[${tag}] ${minute}' ${type} -> ERROR ${r.status}: ${r.data.error}`);
  else if (type !== 'APPEARANCE') console.log(`[${tag}] ${minute}' ${type.padEnd(11)} player ${playerId} -> partition ${r.data.partition}, offset ${r.data.offset}, ${r.data.bytes} bytes`);
}

async function simulate(match, players) {
  const rnd = rng(match.id * 7919 + Date.now());
  const side = (clubId) => {
    const squad = players.filter((p) => p.clubId === clubId);
    const byPos = (pos) => squad.filter((p) => p.position === pos);
    return [byPos('GK')[0], ...byPos('DEF').slice(0, 4), ...byPos('MID').slice(0, 4), ...byPos('FWD').slice(0, 2)];
  };
  const home = side(match.homeClubId), away = side(match.awayClubId);
  console.log(`[${match.home}-${match.away}] starting line-ups: 11 APPEARANCE events per side`);
  for (const p of [...home, ...away]) await send(match, p.id, 'APPEARANCE', 0);

  const conceded = { home: 0, away: 0 };
  const minutes = Array.from({ length: 9 }, () => 1 + Math.floor(rnd() * 90)).sort((a, b) => a - b);
  for (const minute of minutes) {
    await sleep(DELAY_MS);
    const isHome = rnd() < 0.5, team = isHome ? home : away;
    const roll = rnd();
    if (roll < 0.45) {
      const scorer = pick(team.filter((p) => p.position !== 'GK'), rnd);
      const assist = pick(team.filter((p) => p.id !== scorer.id && p.position !== 'GK'), rnd);
      await send(match, scorer.id, 'GOAL', minute);
      await send(match, assist.id, 'ASSIST', minute);
      conceded[isHome ? 'away' : 'home']++;
    } else if (roll < 0.9) {
      await send(match, pick(team, rnd).id, 'YELLOW_CARD', minute);
    } else {
      await send(match, pick(team, rnd).id, 'RED_CARD', minute);
    }
  }
  for (const [name, team] of [['home', home], ['away', away]]) {
    if (conceded[name] === 0) for (const p of team.filter((x) => x.position !== 'FWD')) await send(match, p.id, 'CLEAN_SHEET', 90);
  }
  await sleep(DELAY_MS * 2); // give scoring-service time to process the goal before we close the match
  const final = await api.match('POST', `/matches/${match.id}/finish`);
  console.log(`[${match.home}-${match.away}] final whistle: ${final.data.home_score}:${final.data.away_score}`);
}

async function main() {
  const [a, b] = process.argv.slice(2);
  const matches = (await api.query('GET', '/matches')).data.rows;
  const players = (await api.query('GET', '/players')).data.rows;
  const selected = a === 'gw' ? matches.filter((m) => m.gameweek === Number(b || 1)) : matches.filter((m) => m.id === Number(a || 1));
  if (!selected.length) throw new Error('match not found');
  await Promise.all(selected.map((m) => simulate(m, players)));
}

main().catch((e) => { console.error(e.message); process.exit(1); });
