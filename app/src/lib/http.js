const express = require('express');
const { log } = require('./log');

class HttpError extends Error {
  constructor(status, message) { super(message); this.status = status; }
}

// Wraps an async handler, so its errors go to the error handler.
const handle = (fn) => (req, res, next) => fn(req, res, next).catch(next);

function createApp() {
  const app = express();
  app.use(express.json());
  app.get('/health', (req, res) => res.json({ ok: true }));
  return app;
}

function start(app, port) {
  app.use((err, req, res, next) => { // eslint-disable-line no-unused-vars
    const status = err.status || 500;
    if (status >= 500) log('ERROR', req.method, req.path, err.message);
    res.status(status).json({ error: err.message, code: err.code });
  });
  app.listen(port, () => log(`listening on :${port}`));
}

module.exports = { HttpError, handle, createApp, start };
