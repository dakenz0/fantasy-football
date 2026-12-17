const { SERVICE_NAME } = require('./config');

function log(...args) {
  console.log(new Date().toISOString().slice(11, 23), `[${SERVICE_NAME}]`, ...args);
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

module.exports = { log, sleep };
