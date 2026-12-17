// All settings come from environment variables (docker-compose.yml sets them).
module.exports = {
  SERVICE_NAME: process.env.SERVICE_NAME || 'app',
  PORT: Number(process.env.PORT || 3000),
  PRIMARY_URL: process.env.PRIMARY_URL || 'postgres://fantasy:fantasy@localhost:5434/fantasy',
  REPLICA_URL: process.env.REPLICA_URL || 'postgres://fantasy:fantasy@localhost:5435/fantasy',
  KAFKA_BROKERS: (process.env.KAFKA_BROKERS || 'localhost:29092,localhost:29093,localhost:29094').split(','),
  REDIS_URL: process.env.REDIS_URL || 'redis://localhost:6380',
  TEAM_SERVICE_URL: process.env.TEAM_SERVICE_URL || 'http://localhost:3001',
  MATCH_SERVICE_URL: process.env.MATCH_SERVICE_URL || 'http://localhost:3002',
  QUERY_SERVICE_URL: process.env.QUERY_SERVICE_URL || 'http://localhost:3000',
};
