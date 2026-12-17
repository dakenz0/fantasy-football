-- =====================================================================
-- Fantasy Football database schema (PostgreSQL 16)
-- Money is stored as integers (tenths of a million): 75 = 7.5M. No float for money.
-- =====================================================================

-- ---------- Reference data (real football) ----------
CREATE TABLE clubs (
  id          SERIAL PRIMARY KEY,
  name        TEXT NOT NULL UNIQUE,
  short_name  CHAR(3) NOT NULL UNIQUE
);

CREATE TABLE players (
  id          SERIAL PRIMARY KEY,
  club_id     INT  NOT NULL REFERENCES clubs(id),
  full_name   TEXT NOT NULL,
  position    TEXT NOT NULL CHECK (position IN ('GK', 'DEF', 'MID', 'FWD')),
  price       INT  NOT NULL CHECK (price > 0),
  -- Document part of the model: flexible attributes without a fixed schema (nationality, number, injuries...)
  attrs       JSONB NOT NULL DEFAULT '{}'
);
CREATE INDEX idx_players_club           ON players (club_id);
CREATE INDEX idx_players_position_price ON players (position, price);
CREATE INDEX idx_players_attrs          ON players USING GIN (attrs);   -- for queries like attrs @> '{...}'

CREATE TABLE gameweeks (
  id         INT PRIMARY KEY,
  name       TEXT NOT NULL,
  starts_at  TIMESTAMPTZ NOT NULL,
  ends_at    TIMESTAMPTZ NOT NULL
);

CREATE TABLE matches (
  id            SERIAL PRIMARY KEY,
  gameweek_id   INT NOT NULL REFERENCES gameweeks(id),
  home_club_id  INT NOT NULL REFERENCES clubs(id),
  away_club_id  INT NOT NULL REFERENCES clubs(id),
  kickoff       TIMESTAMPTZ NOT NULL,
  status        TEXT NOT NULL DEFAULT 'SCHEDULED' CHECK (status IN ('SCHEDULED', 'LIVE', 'FINISHED')),
  home_score    INT NOT NULL DEFAULT 0,
  away_score    INT NOT NULL DEFAULT 0,
  CHECK (home_club_id <> away_club_id)
);
CREATE INDEX idx_matches_gameweek ON matches (gameweek_id);

-- ---------- Fantasy part (users) ----------
CREATE TABLE users (
  id          SERIAL PRIMARY KEY,
  username    TEXT NOT NULL UNIQUE,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE fantasy_teams (
  id            SERIAL PRIMARY KEY,
  user_id       INT  NOT NULL UNIQUE REFERENCES users(id),
  name          TEXT NOT NULL,
  budget        INT  NOT NULL CHECK (budget >= 0),     -- last line of defense against a negative budget
  total_points  INT  NOT NULL DEFAULT 0,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Many-to-many link: team <-> players
CREATE TABLE squad_players (
  team_id         INT NOT NULL REFERENCES fantasy_teams(id) ON DELETE CASCADE,
  player_id       INT NOT NULL REFERENCES players(id),
  purchase_price  INT NOT NULL,
  added_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (team_id, player_id)
);
-- scoring-service looks for "all teams that have player X" -> needs an index on player_id
CREATE INDEX idx_squad_players_player ON squad_players (player_id);

-- Transfer log (append-only history)
CREATE TABLE transfers (
  id          BIGSERIAL PRIMARY KEY,
  team_id     INT NOT NULL REFERENCES fantasy_teams(id) ON DELETE CASCADE,
  player_in   INT REFERENCES players(id),
  player_out  INT REFERENCES players(id),
  price_in    INT,
  price_out   INT,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_transfers_team ON transfers (team_id, created_at);

-- ---------- Points: a PARTITIONED table ----------
-- Each match event (goal, assist...) = one row. There are many rows, and queries are almost always "per gameweek",
-- so we split the table into partitions by gameweek (LIST partitioning).
-- Pros: partition pruning (a query for gameweek 2 reads only player_points_gw2),
-- old gameweeks can be archived/deleted as a whole partition (DETACH / DROP) without a heavy DELETE.
CREATE TABLE player_points (
  gameweek_id  INT  NOT NULL,
  event_id     UUID NOT NULL,
  match_id     INT  NOT NULL,
  player_id    INT  NOT NULL REFERENCES players(id),
  event_type   TEXT NOT NULL,
  minute       INT,
  points       INT  NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (gameweek_id, event_id)   -- the partition key must be part of the PK
) PARTITION BY LIST (gameweek_id);

CREATE TABLE player_points_gw1 PARTITION OF player_points FOR VALUES IN (1);
CREATE TABLE player_points_gw2 PARTITION OF player_points FOR VALUES IN (2);
CREATE TABLE player_points_gw3 PARTITION OF player_points FOR VALUES IN (3);
CREATE TABLE player_points_gw4 PARTITION OF player_points FOR VALUES IN (4);
CREATE TABLE player_points_gw5 PARTITION OF player_points FOR VALUES IN (5);
CREATE TABLE player_points_default PARTITION OF player_points DEFAULT;
CREATE INDEX idx_player_points_player ON player_points (player_id);  -- created in every partition

CREATE TABLE team_gameweek_points (
  team_id      INT NOT NULL REFERENCES fantasy_teams(id) ON DELETE CASCADE,
  gameweek_id  INT NOT NULL,
  points       INT NOT NULL DEFAULT 0,
  PRIMARY KEY (team_id, gameweek_id)
);
CREATE INDEX idx_team_gw_points_rank ON team_gameweek_points (gameweek_id, points DESC);

-- ---------- Reliable messaging ----------
-- Idempotent consumer: the id of every processed event. Repeat -> PK conflict -> skip.
CREATE TABLE processed_events (
  consumer      TEXT NOT NULL,
  event_id      UUID NOT NULL,
  processed_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);

-- Transactional outbox: events are written in the same transaction as the business data.
CREATE TABLE outbox (
  id              BIGSERIAL PRIMARY KEY,
  aggregate_type  TEXT  NOT NULL,
  aggregate_id    TEXT  NOT NULL,
  event_type      TEXT  NOT NULL,
  payload         JSONB NOT NULL,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at    TIMESTAMPTZ
);
-- Partial index: only unpublished rows -> the relay finds them at once.
CREATE INDEX idx_outbox_unpublished ON outbox (id) WHERE published_at IS NULL;
