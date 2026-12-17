# Defense notes: Fantasy Football

Author: Daulet

## 0. The project in 30 seconds

> "This is fantasy football. A user builds a team of 11 players with a budget of 100M. During real matches,
> events — a goal, an assist, a card — are published to Kafka. The scoring service reads them. In one transaction
> it saves the points in PostgreSQL and gives them to every team that has this player. The leaderboard
> is updated in Redis. The load comes in peaks: all matches of a gameweek run at the same time, and thousands of users
> look at the ranking at that moment. So writes go to the primary, reads go to the replica and Redis,
> and event processing scales with Kafka partitions."

Why fantasy football fits the course requirements:
- **peak load** (weekends, all matches at once) → we need partitions and horizontal scaling of consumers;
- **money (budget) and squad limits** → we need ACID transactions and protection from race conditions;
- **many ranking reads** → replica and cache;
- **a stream of events** → event-driven architecture.

---

## 1. Demo plan (≈ 8 minutes)

Before the defense: start Docker Desktop, then run `docker compose up -d` (it keeps the data: gameweeks 1–3 are already played).
Wait 1 minute and check `docker compose ps`: all services are Up / healthy, including `kafka-1`, `kafka-2`, `kafka-3` (`demo-seed` and `kafka-init` show `Exited (0)`, this is normal).
Open http://localhost:3000 and http://localhost:8080. The terminal is in the project folder.

> ⚠️ **Full reset — deletes ALL data** (the database: gameweeks 1–3 and all users; also the Kafka and Redis volumes): `docker compose down -v && docker compose up -d --build`.
> Do NOT run it before the defense.

| # | What I do | Command | What I say |
|---|---|---|---|
| 1 | Show the architecture | `docs/architecture.png` | 6 services, PostgreSQL primary+replica, a Kafka cluster of 3 brokers, Redis. Writes → primary, reads → replica/Redis. |
| 2 | Show that everything runs | `docker compose ps` | One `docker compose up`. `demo-seed` created 6 users with teams through the API. Clubs and players are real (6 KPL clubs, 2026 squad lists). The ranking shows user nicknames. |
| 3 | Gameweek matches in real time | `docker compose exec query-service node scripts/simulate-match.js gw 4` | Gameweek 4 (matches 10–12) has not been played yet. 3 matches in parallel. In the output you see: events of one match always go to one partition (key = match_id). Before I run it, I open the **GW 4** tab on the page: the Matches card shows KAI–AKT, AST–SHA, ORD–TOB with live scores, and the GW 4 leaderboard and events update in real time. |
| 4 | Kafka UI | http://localhost:8080 → Topics → match-events → Messages | Messages are in Protobuf; the UI decodes them with the .proto file. Consumers → two groups read one topic independently. |
| 5 | Format | `curl localhost:3002/encoding-demo` | JSON 164 bytes, Protobuf 57 bytes (−65%). |
| 6 | Transactions and races | `docker compose exec query-service node scripts/concurrency-test.js` | unsafe → lost update, more budget spent, 6 forwards. lock and serializable → invariants are OK. |
| 7 | Idempotence | send one event 2 times with the same `eventId` (command below) | The second one reached Kafka, but the consumer skipped it: `processed_events`. |
| 8 | DLQ | `curl -X POST localhost:3002/debug/poison -H 'content-type: application/json' -d '{"matchId":1}'` | The broken message went to `match-events-dlq`. Processing did not stop. |
| 9 | Scaling | `docker compose up -d --scale scoring-service=3` and `docker compose logs scoring-service \| grep "assigned partitions"` | Rebalance: each instance got one partition. With more than 3, the extra ones stay idle. |
| 10 | Kafka failure | `docker compose stop kafka-1 kafka-2 kafka-3` → buy/sell a player → `docker compose start kafka-1 kafka-2 kafka-3` | The transfer worked. The event waited in the outbox. After Kafka started, the relay sent it. |
| 11 | One Kafka broker fails | see section 6 | `docker compose stop kafka-2`: the ISR shrinks from 3 to 2 replicas, the app still works. Start it again: the ISR is back to 3. |
| 12 | Replication and read-your-writes | see section 5 | Pause the replica → a read without minLsn does not see the write; with minLsn it reads from the primary. |

Command for step 7 (idempotence):
```bash
for i in 1 2; do curl -s -X POST localhost:3002/matches/5/events -H 'content-type: application/json' \
  -d '{"playerId":5,"type":"GOAL","minute":10,"eventId":"11111111-2222-3333-4444-555555555555"}'; echo; done
docker compose logs scoring-service --tail 3      # "already processed -> skip (idempotence)"
```

---

## 2. By grading criteria

### 2.1 System Architecture & Foundations (10)

**What we have.** Microservices on Node.js (one image, different commands):
`team-service` (writes, transactions), `match-service` (takes events), `scoring-service` and `notification-service` (consumers),
`outbox-relay`, `query-service` (reads + UI). Storage: PostgreSQL primary + replica, Kafka (3 brokers), Redis.

**Three properties of data-intensive systems (Kleppmann, ch. 1):**
- **Reliability**: transactions, idempotent consumer, outbox, DLQ, Kafka replication (3 copies, `min.insync.replicas=2`, `acks=all`), fallback to primary/SQL when the replica/Redis fails, `restart: unless-stopped`.
- **Scalability**: load parameters are events per second during a gameweek and ranking requests per second. We scale consumers (up to the number of partitions), and reads with replicas and Redis.
- **Maintainability**: small services with one job each, a shared library `app/src/lib`, everything starts with one command.

**Why this stack:**
- PostgreSQL — we need ACID transactions for the budget and JOINs. It has JSONB, built-in replication and partitioning.
- Kafka — a durable event log (you can read it again), partitions = parallel work with order kept, consumer groups, KRaft.
  RabbitMQ deletes a message after delivery and cannot replay history. For a stream of match events a log is better.
- Redis — a sorted set solves ranking in O(log N). In SQL we would have to sort the whole table.
- Node.js — async I/O, good for I/O services. I know it best.

**Question: "Why not a monolith?"** — Different load: match events and scoring scale separately from the transfer API.
If a consumer fails, buying players still works. But the services are small and share code, to keep it simple.

### 2.2 Data Models, Query Languages, Storage & Retrieval (15)

**Data models — we use four at once:**
1. **Relational** (normalized): `clubs`, `players`, `users`, `fantasy_teams`, `squad_players` (many-to-many link), `transfers`, `matches`, `gameweeks`. Foreign keys, CHECK constraints (`budget >= 0`, position from a list).
2. **Document**: `players.attrs JSONB` — nationality, shirt number, injury. Flexible schema without migrations. The query `attrs @> '{"nationality":"Brazil"}'` uses a **GIN index**.
3. **Key-value / sorted set** in Redis: `lb:overall`, `lb:gw:N` (ranking), `team:usernames` (hash: team id → owner nickname), `feed` (list).
4. **Event log** — Kafka topics, append-only.

**Query languages:** SQL (declarative) — `JOIN`, `GROUP BY`, window function `RANK() OVER`, `FILTER`, `json_agg`, JSONB operators, `ON CONFLICT` (upsert), `FOR UPDATE SKIP LOCKED`. Redis — imperative commands (`ZADD`, `ZREVRANGE`, `LPUSH`).

Where to look: `db/primary/01-schema.sql`, queries — `app/src/query-service.js` (`/players/top`, `/teams/:id`, `/players`).

**Storage and indexes:**
- B-tree: PK, `idx_squad_players_player` (scoring finds teams by player), `idx_players_position_price`, `idx_team_gw_points_rank`.
- GIN: `idx_players_attrs` for JSONB.
- **Partial index** `idx_outbox_unpublished ... WHERE published_at IS NULL` — small, only unsent rows.
- Show the plan: `curl 'localhost:3000/system/explain?gw=1'` → `Bitmap Index Scan on player_points_gw1_pkey`, only one partition is scanned.

**Questions:**
- *Why is money an INT?* — Float is not exact (0.1+0.2≠0.3). We store tenths of a million: 75 = 7.5M.
- *B-tree vs LSM-tree?* — PostgreSQL uses a B-tree (update in place + WAL), good for reads. LSM (Cassandra, RocksDB) — write to memory, then write to disk sequentially + compaction; better for very frequent writes. Kafka is basically an append-only log of segments, close to the LSM idea but without merging.
- *How does Redis store a sorted set?* — skiplist + hash table: insert O(log N), top K in O(log N + K).
- *Why JSONB and not separate columns?* — players have different attributes, they change, and we rarely search by them. Frequent fields (position, price) are normal columns with an index.
- *What is WAL?* — write-ahead log: a change goes to the log first, then to the tables. It is needed for crash recovery and for replication.

### 2.3 Encoding & Data Formats (5)

- `match-events` — **Protobuf** (`app/proto/match_event.proto`, codec `app/src/lib/codec.js`). High volume, so size and a strict schema matter.
- REST API and `team-events` (outbox) — **JSON**: people can read it, easy for the browser, few events.
- Kafka message headers have `content-type` and `schema: fantasy.MatchEvent/v1`.
- `curl localhost:3002/encoding-demo` → JSON 164 bytes vs Protobuf 57 bytes. Protobuf sends field numbers (tags) and values (varint), not field names.

**Schema evolution:**
- Add a field: `string comment = 9;` — old consumers skip it (**forward compatibility**), new consumers read old messages with an empty value (**backward compatibility**).
- We never change or reuse field numbers. A removed field → `reserved 9;`.
- A new event type in the enum: the old scoring-service does not know the type → it treats the message as permanently broken → DLQ, not a crash.

**Question: "Why Protobuf and not Avro?"** — Avro is smaller (no field numbers), but to read it you need the writer's schema → usually a Schema Registry. Protobuf is easier to run: the schema is in a file, compatibility comes from field numbers.

### 2.4 Replication & Partitioning (10)

**PostgreSQL replication (streaming, single-leader):**
- `postgres-primary` takes all writes. `postgres-replica` copies it with `pg_basebackup` on the first start and then keeps receiving WAL (`db/replica/replica-entrypoint.sh`).
- We use a **replication slot** `replica_slot`: the primary does not delete WAL until the replica has received it.
- Replication is **asynchronous**: a commit on the primary does not wait for the replica → fast, but the replica can be behind (replication lag).
- Status: `curl localhost:3000/system/replication` or the line on the page (`state: streaming`, lag in WAL bytes).
- Synchronous replication: uncomment `synchronous_standby_names=replica1` in `docker-compose.yml`. Then a commit waits for the replica (no data loss if the primary fails), but if the replica fails, writes hang.

**Partitioning — on two levels:**
1. **Kafka**: `match-events` — 3 partitions, key = `match_id`, partition = `murmur2(key) % 3`. All events of one match go to one partition → strict order inside a match. Different matches are processed in parallel by different consumers.
   Max parallelism in a group = number of partitions (show `--scale scoring-service=3`).
2. **PostgreSQL**: `player_points PARTITION BY LIST (gameweek_id)` — a separate table for each gameweek + `DEFAULT`.
   Pros: partition pruning (a query for one gameweek reads one partition). An old season is removed with `DROP TABLE player_points_gw1` at once, without a huge DELETE.

**Questions:**
- *Why is the Kafka partition key match_id and not player_id?* — we need the order of events inside a match (goal → then clean sheet). Order between matches is not needed.
- *What if we go to 4 partitions?* — `kafka-topics.sh --alter --partitions 4`. New messages of some matches go to another partition → during the switch the order can break. So you choose the number of partitions with a reserve in advance.
- *Partitioning vs sharding?* — our partitions are on one PostgreSQL server. Sharding puts different parts of the data on different servers (for example Citus, key `team_id`). Problems: queries and transactions across shards.
- *Why LIST and not RANGE/HASH?* — queries are almost always "per gameweek", there are few gameweeks and they are discrete. RANGE is good for dates, HASH for an even spread (for example, users).
- *What about Kafka replication?* — we have 3 brokers. Every topic has `replication.factor=3` and `min.insync.replicas=2`, and all producers use `acks=all` (`acks: -1`). A write succeeds only when at least 2 copies have it. So one broker can fail and no data is lost; if 2 brokers fail, writes stop (but no data is lost). Internal topics (`__consumer_offsets`) also have 3 copies.

### 2.5 Transactions & Consistency (15) — the most important part

**The main transaction is a transfer** (`app/src/team-service.js`, functions `applyTransfer` and `runTransfer`):
```
BEGIN
  SELECT ... FROM fantasy_teams WHERE id = $1 FOR UPDATE    -- lock the team row
  read the squad, check: budget, ≤11 players, position limits 1-4-4-2, ≤3 from one club
  UPDATE fantasy_teams SET budget = ...
  DELETE / INSERT squad_players
  INSERT transfers                                           -- history
  INSERT outbox (event TRANSFER_COMPLETED)                   -- for Kafka, in the same transaction
COMMIT
```
Atomicity: in a transfer (sell + buy) either both steps happen, or none.

**Three modes** (parameter `mode`), test `scripts/concurrency-test.js` — 12 parallel purchases of expensive players:

| Mode | How it works | Result |
|---|---|---|
| `unsafe` | READ COMMITTED without a lock | ❌ **lost update**: every transaction read the old budget and squad. 12 players bought, 6 forwards, more than 100M spent. It is also **write skew**: each one checked the limit on an old snapshot. |
| `lock` | READ COMMITTED + `SELECT ... FOR UPDATE` | ✅ transactions of one team wait in a queue (pessimistic locking). |
| `serializable` | `SERIALIZABLE` (SSI), no explicit lock | ✅ PostgreSQL finds the conflict and rolls the transaction back with error `40001`. We retry it after a pause (optimistic approach; the output shows the number of retries). |

Plus the last line of defense in the schema: `CHECK (budget >= 0)`. But the test shows that CHECK does not save us from lost update: the budget did not go below zero, but it is wrong.

**Other transactions:**
- `scoring-service`: one transaction = `processed_events` + `player_points` + match score + points of all owner teams. Teams are locked in one order (`ORDER BY t.id FOR UPDATE`) — this prevents **deadlock** between parallel partitions. A deadlock (`40P01`) is still caught and retried.
- `outbox-relay`: `FOR UPDATE SKIP LOCKED` — several relays do not take the same rows.

**Consistency models in the system:**
- Transfers — **strong** consistency: one primary + locks.
- Reads from the replica — **eventual consistency** (the replica can be behind).
- **Read-your-writes**: team-service returns `lsn` after a write. query-service checks `pg_last_wal_replay_lsn() >= lsn` on the replica; if not, it reads from the primary (`app/src/lib/db.js`, `readQuery`).
- The leaderboard in Redis is eventual: it is updated after commit. Once a minute and on reconnect it is synced with PostgreSQL (anti-entropy). The source of truth is PostgreSQL.
- Between services — eventual, through events (after a transfer the feed updates in a fraction of a second).

**Questions:**
- *PostgreSQL isolation levels?* — READ COMMITTED (default: each query sees what was committed when the query started), REPEATABLE READ (one snapshot for the whole transaction — snapshot isolation), SERIALIZABLE (SSI: as if transactions ran one after another). READ UNCOMMITTED in PostgreSQL works like READ COMMITTED.
- *What is MVCC?* — each row keeps versions (xmin/xmax). Readers do not block writers. Each transaction sees its own snapshot.
- *Pessimistic vs optimistic locking?* — FOR UPDATE: wait in advance, good when conflicts are frequent. SERIALIZABLE / row version: do not wait, retry on conflict, good when conflicts are rare.
- *Why not two-phase commit (2PC) between PostgreSQL and Kafka?* — 2PC is slow and blocks if the coordinator fails, and Kafka does not support it with PostgreSQL. The outbox gives atomicity with a local transaction + at-least-once delivery.

### 2.6 Distributed Systems Fundamentals (10)

**Failures and what happens** (all tested):

| Failure | How to show | Behavior |
|---|---|---|
| Kafka is down | `docker compose stop kafka-1 kafka-2 kafka-3` | Transfers work, events wait in `outbox`. `match-service` answers 503 after 5 s. After `start kafka-1 kafka-2 kafka-3` the relay sends what was waiting. |
| One Kafka broker is down | `docker compose stop kafka-2` | Nothing breaks. The ISR shrinks to 2 replicas, leaders move to live brokers, writes with `acks=all` still succeed (2 ≥ `min.insync.replicas`). After start, the broker catches up in a few seconds. See section 6. |
| Two Kafka brokers are down | `docker compose stop kafka-2 kafka-3` | Writes stop: only 1 copy is in sync (< 2), and the controller quorum has no majority. `match-service` answers 503 after 5 s. Reads still work. After start, everything recovers in a few seconds. |
| Timeout = unknown result | same, a match event | The message can still arrive after the timeout. The client retries with the same `eventId` → the idempotent consumer drops the duplicate. |
| Consumer is down | `docker compose stop scoring-service`, play a match, `start` | **Lag** grows in Kafka. After start, the consumer continues from the last committed offset. Nothing is lost. |
| Crash between DB commit and offset commit | (theory) | The message comes again → `processed_events` does not let us add points twice. |
| Broken message (poison) | `/debug/poison` | Goes to the DLQ with `x-error` headers. The partition is not blocked. |
| PostgreSQL primary is down for scoring | `docker compose stop postgres-primary` for 10–20 s | Retries with exponential backoff, `heartbeat()` so we are not removed from the group. If it does not help → the consumer restarts, the message is not lost (we do not send it to the DLQ — the message is fine). |
| Replica is down | `docker compose stop postgres-replica` | Reads go to the primary automatically. The answer has `source: primary (replica is down)`. |
| Replica is behind | `pg_wal_replay_pause()` | See section 5: without `minLsn` — old data, with `minLsn` — correct. |
| Redis is down | `docker compose stop redis` | The ranking is computed with an SQL query on the replica. After Redis starts, it loads its data from the AOF file, and the leaderboard is synced with PostgreSQL again. |
| Rebalance | `--scale scoring-service=3` / stop one instance | Kafka moves partitions between the live consumers. |

**Clocks:** `occurred_at_ms` comes from the service clock and is only for information. The order of events is set by the **offset in the Kafka partition**, not by time (clocks on different machines drift).

**Delivery guarantees:** the producer is idempotent (`idempotent: true`, `acks: all`) → the broker drops repeats on retries. Consumer — at-least-once + idempotent processing = exactly-once effect.

**Questions:**
- *CAP theorem?* — during a network partition we choose between consistency and availability. Transfers are CP (if the primary is down, a purchase fails, but the budget stays correct). Ranking and feed are AP (we return slightly old data from the replica/Redis).
- *Split brain?* — if we promote the replica to primary while the old primary is still alive, there are two leaders. We need fencing (turn off the old one) and consensus to choose the leader.

### 2.7 Consistency & Consensus (part of 2.5–2.6, often asked separately)

- **Kafka KRaft**: cluster metadata (which topics exist, who leads a partition) is kept by a quorum of controllers using the **Raft** protocol (we have 3 controllers — each broker is also a controller; the cluster survives one failure, because a majority of 2 of 3 is needed). Before, ZooKeeper (ZAB) did this.
- **Consumer group**: a coordinator broker decides which consumer gets which partition; on failure — rebalance.
- **PostgreSQL**: one leader, manual failover:
  ```bash
  docker compose stop postgres-primary
  docker compose exec postgres-replica psql -U fantasy -d fantasy -c "SELECT pg_promote()"
  ```
  Automatic failover in production: Patroni + etcd/Consul (etcd uses Raft to choose the leader).
- **Linearizability**: the budget write is linearizable (one primary + lock). A read from the replica is not.

### 2.8 Event-Driven Architecture (15)

- **Topics:** `match-events` (Protobuf, 3 partitions, key=match_id), `team-events` (JSON, 3 partitions, key=team_id), `match-events-dlq`.
- **Publish/subscribe:** two consumer groups (`scoring-service`, `notification-service`) read the same `match-events`, each with its own offsets. We can add a new service (for example, statistics) without touching the others.
- **Transactional outbox** (`team-service` → `outbox` → `outbox-relay` → `team-events`): solves the **dual write** problem — we cannot write to PostgreSQL and Kafka atomically. We write to one DB in one transaction, and delivery happens separately.
- **Idempotent consumer:** `processed_events (consumer, event_id)` in the same transaction as the points. In notification-service — deduplication in Redis with `SET NX`.
- **DLQ:** messages that cannot be fixed (cannot be decoded, unknown player/type) → `match-events-dlq` with the original bytes and the reason in headers. Temporary errors → retries, not DLQ.
- **Order:** guaranteed inside a partition → inside a match.
- **Kafka as a log:** the consumer subscribes with `fromBeginning: true`. We can rebuild data by reading the topic from the start (event sourcing / replay).

**Questions:**
- *Why does match-service have no outbox?* — it writes nothing to the DB. A match event is a primary fact, and Kafka is its source of truth. Publishing is a single write.
- *How to reprocess the DLQ?* — fix the cause and write a small script that reads `match-events-dlq` and sends the messages back to `match-events` (`processed_events` drops duplicates).
- *Why is event-driven better than REST calls between services?* — loose coupling (the producer does not know the consumers), buffering during peaks and when a consumer is down, replay of history. Minus — eventual consistency and harder debugging.

### 2.9 Implementation (10) and Demo (10)

- Business logic: squad rules 1-4-4-2, club limit, budget, scoring rules by position (`app/src/lib/scoring-rules.js`), match score, gameweek and overall ranking.
- Everything starts with `docker compose up`. There are healthchecks and the right start order (`depends_on: condition`).
- Demo data: 6 real KPL clubs and 84 real players from the 2026 squad lists (positions and numbers are from the lists; prices, `preferred_foot` and `injured` are demo values), match simulation (`scripts/`).

---

## 3. "Change X" — typical teacher requests

| Request | What to change |
|---|---|
| Squad of 15 players, 2 goalkeepers | `SQUAD_RULES` in `app/src/lib/scoring-rules.js`, then `docker compose up -d --build` |
| Defender goal = 8 points | `RULES.GOAL.DEF` in the same file |
| New event type (for example PENALTY_SAVED) | `enum EventType` in `.proto` (new number `7`), add it to `RULES`. Old consumers send such events to the DLQ and do not crash. |
| New field in an event | in `.proto`: `string comment = 9;` + pass it in `match-service`. Compatibility is kept. |
| New gameweek | `CREATE TABLE player_points_gw6 PARTITION OF player_points FOR VALUES IN (6);` + a row in `gameweeks` |
| More Kafka partitions | `docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --alter --topic match-events --partitions 6` |
| Synchronous replication | uncomment `synchronous_standby_names` in `docker-compose.yml`, `docker compose up -d postgres-primary` |
| Make serializable the default mode | `const mode = params.mode \|\| 'lock'` → `'serializable'` in `runTransfer` |
| New read endpoint | add `app.get(...)` in `query-service.js`, use `readQuery` (replica + fallback) |
| Turn off the lock and show the race | `concurrency-test.js unsafe` or remove `FOR UPDATE` in `loadTeam` |

After a code change: `docker compose up -d --build <service>`.

---

## 4. Honest limits (better to say them myself)

- The 3 Kafka brokers run on one laptop: they share one disk and one machine, so this shows how replication works, but it is not real fault tolerance. Each node is also a controller (combined mode); in production controllers usually run on separate nodes.
- PostgreSQL failover is manual (`pg_promote`), no Patroni.
- No user authentication — not a goal of the project.
- Redis uses AOF (`appendonly yes`), so the feed survives a restart. But Redis is still only a cache: PostgreSQL is the source of truth, and the leaderboard is rebuilt from it.
- `SIMULATED_WORK_MS=30` in team-service — an artificial pause, so the race in the test is always visible.

---

## 5. Replica and read-your-writes demo

```bash
# 1. Stop applying WAL on the replica (the replica runs but is "frozen")
docker compose exec postgres-replica psql -U fantasy -d fantasy -c "SELECT pg_wal_replay_pause()"

# 2. Create a user -> the answer has teamId and lsn
curl -s -X POST localhost:3001/users -H 'content-type: application/json' -d '{"username":"demo1","teamName":"Demo"}'

# 3. Read from the replica without lsn -> "Team not found" (the replica is behind)
curl -s localhost:3000/teams/<teamId>
# 4. With lsn -> query-service sees the lag and reads from the primary
curl -s "localhost:3000/teams/<teamId>?minLsn=<lsn>"
# 5. The lag is visible here (lag_bytes > 0)
curl -s localhost:3000/system/replication

# 6. Resume
docker compose exec postgres-replica psql -U fantasy -d fantasy -c "SELECT pg_wal_replay_resume()"
```

Check that the replica is read only:
```bash
docker compose exec postgres-replica psql -U fantasy -d fantasy -c "INSERT INTO clubs(name, short_name) VALUES ('X','XXX')"
# ERROR: cannot execute INSERT in a read-only transaction
```

## 6. Kafka broker failure demo

The cluster has 3 brokers. Every topic has 3 copies (RF 3) and `min.insync.replicas=2`. Producers use `acks=all`.

```bash
# 1. Before: every partition has 3 replicas in sync (Isr: 1,2,3 in any order)
docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic match-events

# 2. Stop one broker
docker compose stop kafka-2

# 3. Describe again: Isr has only 2 brokers (for example "Isr: 1,3"),
#    and partitions that were led by broker 2 now have a new leader
docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic match-events

# 4. The app still works: a write with acks=all succeeds (2 copies ≥ min.insync.replicas=2)
curl -X POST localhost:3002/debug/poison -H 'content-type: application/json' -d '{"matchId":10}'   # 202, goes to the DLQ
curl -s localhost:3000/leaderboard                                                                  # reads work
#    (or do a transfer / run step 3 now)

# 5. Start it again: after a few seconds Isr is back to 3 brokers
docker compose start kafka-2
docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --under-replicated-partitions   # empty = all OK
```

What I say:
- "One broker is down, but every message still has 2 copies, so the write is safe, and the app does not notice."
- "When the broker comes back, it copies the missing messages from the leader and joins the ISR again."
- "Leaders do not move back at once; Kafka moves them back to the preferred broker within about 5 minutes."
- "If 2 brokers are down, writes stop, because we require 2 copies. We choose consistency over availability for writes."

## 7. Useful commands

```bash
docker compose ps
docker compose logs -f scoring-service outbox-relay
docker compose exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group scoring-service   # lag
docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe
docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --under-replicated-partitions   # empty = all OK
docker compose exec kafka-1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status   # KRaft leader, voters
docker compose exec postgres-primary psql -U fantasy -d fantasy
  \d+ player_points                       -- partitions
  SELECT tableoid::regclass, count(*) FROM player_points GROUP BY 1;   -- rows in each partition
  SELECT * FROM pg_stat_replication;
  SELECT * FROM outbox ORDER BY id DESC LIMIT 5;
docker compose exec redis redis-cli ZREVRANGE lb:overall 0 4 WITHSCORES
```
