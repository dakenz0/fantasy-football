# ⚽ Fantasy Football — a high-load / data-intensive project

Author: **Daulet**

Final project for the course **Data-Intensive Application Development**.
A user builds a fantasy team from real football players and must stay inside a budget. The demo data has
6 clubs from the Kazakhstan Premier League (Kairat, Astana, Ordabasy, Shakhter, Aktobe, Tobol) and 14 players
from each club's 2026 squad list. Player prices are not real (demo values). The leaderboard shows user nicknames.
During a match, events (goal, assist, card...) go through **Kafka**. They update the points
in **PostgreSQL** and the leaderboard in **Redis** in real time.

![Architecture](docs/architecture.png)

## Stack

| Part | Technology | Why |
|---|---|---|
| Services | Node.js 22 + Express | 6 small services, one Docker image |
| Main DB | PostgreSQL 16 **primary + streaming replica** | ACID transactions, partitioning, reads from the replica |
| Broker | Apache Kafka 3.9, **cluster of 3 brokers** (KRaft, no ZooKeeper) | event-driven messaging, partitions by `match_id`; every topic has 3 copies (RF 3, `min.insync.replicas=2`), producers use `acks=all` |
| Cache / ranking | Redis 7 with AOF | sorted set for the leaderboard, list for the feed; AOF keeps the data after a restart (PostgreSQL is still the source of truth) |
| Event format | **Protobuf** (match-events), JSON (REST, team-events) | small binary format with a schema |
| Kafka UI | kafbat/kafka-ui | see topics, partitions, lag, messages |

## Services

| Service | Port | What it does |
|---|---|---|
| `team-service` | 3001 | sign-up, buy/sell players, transfers (transactions) → writes an event to `outbox` |
| `outbox-relay` | — | moves events from the `outbox` table to the Kafka topic `team-events` |
| `match-service` | 3002 | takes match events, encodes them in Protobuf, publishes to `match-events` |
| `scoring-service` | — | consumer group `scoring-service`: adds points (idempotent), DLQ on errors |
| `notification-service` | — | consumer group `notification-service`: event feed in Redis |
| `query-service` | 3000 | read API (replica + Redis) and the web page |

## How to run

You need Docker Desktop (give it at least 4 GB of memory; the whole stack uses about 2 GB). The first start downloads images and builds the app (needs internet).

```bash
docker compose up -d --build
docker compose ps          # wait until everything is Up / healthy (~30-60 s)
```

The `demo-seed` container creates 6 demo users with teams (`daulet_10`, `aruzhan.s`, `timur_kz`,
`dana.k`, `nurik07`, `madi_99`) and then stops (`Exited (0)` is normal).

Open:
- http://localhost:3000 — live page: leaderboard, matches, top players, feed, replication status
- http://localhost:8080 — Kafka UI (topics, partitions, consumer groups, Protobuf messages)

![Web page](docs/ui-screenshot.png)

PostgreSQL ports on the host: primary `5434`, replica `5435` (so they do not clash with a local PostgreSQL on 5432).
Kafka ports on the host: `29092`, `29093`, `29094` (brokers `kafka-1`, `kafka-2`, `kafka-3`); Redis: `6380`.
User / password / database: `fantasy` / `fantasy` / `fantasy`.

```bash
psql -h localhost -p 5434 -U fantasy fantasy      # primary
psql -h localhost -p 5435 -U fantasy fantasy      # replica (read only)
```

## Demo commands

```bash
# Play all matches of gameweek 1 in parallel (watch http://localhost:3000)
docker compose exec query-service node scripts/simulate-match.js gw 1
# One match, slower
docker compose exec -e DELAY_MS=1000 query-service node scripts/simulate-match.js 4

# Race test: 12 parallel purchases for one team in modes unsafe / lock / serializable
docker compose exec query-service node scripts/concurrency-test.js

# Service logs
docker compose logs -f scoring-service

# Kafka: stop one broker, see the ISR shrink, start it again (details in docs/DEFENSE.md, section 6)
docker compose stop kafka-2
docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic match-events
docker compose start kafka-2
```

The full defense plan (what to show and what to say) is in [`docs/DEFENSE.md`](docs/DEFENSE.md).

## API (examples)

```bash
# Create a user and a team (the answer has teamId and lsn)
curl -X POST localhost:3001/users -H 'content-type: application/json' -d '{"username":"ali","teamName":"Ali FC"}'
# Buy a player (mode: lock | serializable | unsafe)
curl -X POST localhost:3001/teams/7/players -H 'content-type: application/json' -d '{"playerId":12}'
# Transfer: sell 12 and buy 40 atomically
curl -X POST localhost:3001/teams/7/transfers -H 'content-type: application/json' -d '{"playerOut":12,"playerIn":40}'
# Sell
curl -X DELETE localhost:3001/teams/7/players/40
# Check the team invariants
curl localhost:3001/teams/7/audit

# Match event
curl -X POST localhost:3002/matches/1/events -H 'content-type: application/json' -d '{"playerId":5,"type":"GOAL","minute":12}'
# Compare JSON and Protobuf
curl localhost:3002/encoding-demo
# "Poison" message -> DLQ
curl -X POST localhost:3002/debug/poison -H 'content-type: application/json' -d '{"matchId":1}'

# Reads
curl localhost:3000/leaderboard            # overall ranking (Redis)
curl 'localhost:3000/leaderboard?gw=1'     # gameweek ranking
curl 'localhost:3000/teams/1?minLsn=0/3000000'   # read-your-writes
curl 'localhost:3000/players?position=FWD&nationality=Brazil'
curl 'localhost:3000/players/top?gw=1'
curl localhost:3000/system/replication
curl 'localhost:3000/system/explain?gw=2'
```

## Project structure

```
docker-compose.yml          all containers
db/primary/00-replication.sh replication user and slot
db/primary/01-schema.sql    DB schema (partitions, indexes, outbox, processed_events)
db/primary/02-seed.sql      6 KPL clubs, 84 real players (2026 squad lists), gameweeks, matches
db/replica/replica-entrypoint.sh  pg_basebackup + start as hot standby
app/proto/match_event.proto Protobuf schema
app/src/lib/                shared code (db, kafka, redis, codec, scoring rules)
app/src/*-service.js        services
app/scripts/                seed, match simulation, race test
config/kafka-ui.yml         Kafka UI settings (Protobuf decoding)
docs/                       architecture diagram and defense notes
```

## Stop / reset

```bash
docker compose down        # stop
docker compose down -v     # stop and delete ALL data: PostgreSQL, Kafka and Redis volumes (the next up starts with an empty DB)
```
