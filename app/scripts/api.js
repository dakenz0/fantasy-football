// A small HTTP client for the scripts (fetch is built into Node 18+).
const cfg = require('../src/lib/config');

async function call(base, method, path, body) {
  const res = await fetch(base + path, {
    method, headers: { 'content-type': 'application/json' }, body: body ? JSON.stringify(body) : undefined,
  });
  const data = await res.json().catch(() => ({}));
  return { status: res.status, ok: res.ok, data };
}

module.exports = {
  team: (m, p, b) => call(cfg.TEAM_SERVICE_URL, m, p, b),
  match: (m, p, b) => call(cfg.MATCH_SERVICE_URL, m, p, b),
  query: (m, p, b) => call(cfg.QUERY_SERVICE_URL, m, p, b),
};
