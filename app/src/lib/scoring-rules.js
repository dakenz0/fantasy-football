// How many points an event gives a player, by the player's position.
const RULES = {
  APPEARANCE:  { GK: 2, DEF: 2, MID: 2, FWD: 2 },
  GOAL:        { GK: 6, DEF: 6, MID: 5, FWD: 4 },
  ASSIST:      { GK: 3, DEF: 3, MID: 3, FWD: 3 },
  YELLOW_CARD: { GK: -1, DEF: -1, MID: -1, FWD: -1 },
  RED_CARD:    { GK: -3, DEF: -3, MID: -3, FWD: -3 },
  CLEAN_SHEET: { GK: 4, DEF: 4, MID: 1, FWD: 0 },
};

function pointsFor(eventType, position) {
  const byPosition = RULES[eventType];
  if (!byPosition) throw new Error(`unknown event type ${eventType}`);
  return byPosition[position];
}

// Squad rules for a fantasy team (business logic for transfers).
const SQUAD_RULES = {
  MAX_PLAYERS: 11,
  MAX_PER_CLUB: 3,
  MAX_BY_POSITION: { GK: 1, DEF: 4, MID: 4, FWD: 2 }, // 4-4-2 formation
  START_BUDGET: 1000, // in tenths of a million: 1000 = 100.0M
};

module.exports = { pointsFor, SQUAD_RULES, RULES };
