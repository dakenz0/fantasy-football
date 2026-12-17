const { Kafka, logLevel, Partitioners } = require('kafkajs');
const cfg = require('./config');

const kafka = new Kafka({
  clientId: cfg.SERVICE_NAME,
  brokers: cfg.KAFKA_BROKERS,
  logLevel: logLevel.ERROR, // WARN is too noisy at startup
  retry: { initialRetryTime: 300, retries: 10 },
});

const TOPICS = {
  // All topics: replication factor 3, min.insync.replicas=2 (see kafka-init in docker-compose.yml).
  MATCH_EVENTS: 'match-events',         // Protobuf, key = match_id, 3 partitions
  MATCH_EVENTS_DLQ: 'match-events-dlq', // "poison" messages that could not be processed
  TEAM_EVENTS: 'team-events',           // JSON from the transactional outbox, key = team_id, 3 partitions
};

// Idempotent producer: the broker drops duplicates when we resend after a network error.
// acks = -1 (all) is required for idempotence: the leader answers only when all in-sync replicas
// (at least min.insync.replicas = 2 of 3) have the message, so one broker can fail without losing it. DefaultPartitioner = murmur2(key) % partitions, same as the Java client.
function createProducer() {
  return kafka.producer({
    idempotent: true,
    maxInFlightRequests: 1,
    createPartitioner: Partitioners.DefaultPartitioner,
  });
}

module.exports = { kafka, TOPICS, createProducer };
