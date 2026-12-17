const Redis = require('ioredis');
const cfg = require('./config');
const { log } = require('./log');

// enableOfflineQueue: false -> if Redis is down, a command fails at once,
// so we can switch to PostgreSQL instead of waiting forever.
const redis = new Redis(cfg.REDIS_URL, {
  maxRetriesPerRequest: 1,
  enableOfflineQueue: false,
  retryStrategy: (times) => Math.min(times * 500, 5000),
});

let lastError = 0;
redis.on('error', (e) => {
  if (Date.now() - lastError > 10000) log('redis error:', e.message);
  lastError = Date.now();
});

module.exports = { redis };
