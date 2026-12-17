// Encode match events to Protobuf and decode them back.
const path = require('path');
const protobuf = require('protobufjs');

const root = protobuf.loadSync(path.join(__dirname, '../../proto/match_event.proto'));
const MatchEvent = root.lookupType('fantasy.MatchEvent');
const EventType = root.lookupEnum('fantasy.EventType');
const EVENT_TYPES = Object.keys(EventType.values).filter((t) => t !== 'EVENT_TYPE_UNSPECIFIED');

function encodeMatchEvent(event) {
  const message = MatchEvent.fromObject(event); // 'GOAL' -> 2, number -> int64, etc.
  const error = MatchEvent.verify(message);
  if (error) throw new Error(`invalid MatchEvent: ${error}`);
  return Buffer.from(MatchEvent.encode(message).finish());
}

function decodeMatchEvent(buffer) {
  const message = MatchEvent.decode(buffer); // throws on garbage bytes
  return MatchEvent.toObject(message, { enums: String, longs: Number, defaults: true });
}

module.exports = { encodeMatchEvent, decodeMatchEvent, EVENT_TYPES };
