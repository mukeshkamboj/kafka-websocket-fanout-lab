# Kafka WebSocket Fan-out Lab

## Use case

A collaborative board app (cards, comments, labels) needs live updates. Users keep a
WebSocket connection open to one of many gateway servers. Each user follows several
boards. When a board changes, everyone currently viewing that board should see the change
instantly, without refreshing.

In this lab: 10,000 users are spread across 10 gateways (1,000 users each), and each
user follows 20 of 200 projects. Each gateway only knows the subscriptions of its own
1,000 users.

## The problem

A change on one project must reach **every gateway that has at least one user following
that project** — in this lab, usually all 10 gateways — and each gateway then pushes it to
its own users.

The backend does not know which user is on which gateway. So something has to take each
update, work out which gateways care about that project, and send a copy to all of them.

## Why it is complex

1. **One event, many destinations.** A single change must be copied to every gateway that
   has an interested user — often all 10 of them. Sending it to just one gateway leaves
   everyone else looking at stale data. Sending every change to every gateway is simple,
   but wasteful: traffic, processing, and filtering grow with the number of gateways, and
   each gateway spends effort discarding events its users do not care about.
2. **The answer to "who needs this update?" is scattered and keeps changing.** Each
   gateway knows only its own users. Users reconnect, leave, and follow or unfollow
   projects all the time, so there is no single, current list of who cares about project
   42. Routing with incomplete or out-of-date knowledge means some users miss updates,
   while others receive updates they do not need.
3. **Delivery and failure overlap.** Sending one update to many gateways is not
   all-or-nothing: some copies succeed while others fail or time out, and the system must
   still make sure everyone who should get the update eventually does. On top of that, the
   part of the system that decides where updates go holds two things that exist nowhere
   else — who is interested in what, and which updates have actually been delivered. If it
   fails mid-flight, recovery has to avoid losing updates, avoid sending duplicates, and
   avoid a gap where updates go nowhere, all while subscriptions keep changing.

In short: **one event must reach many changing destinations, delivery can partially fail,
and the knowledge needed to route and recover is at risk whenever the component holding it
goes down.**

**Scope note:** This design is intentionally a simple, working solution to the fan-out
problem. Its purpose is to demonstrate the core mechanics end to end, not to serve as a
blueprint for very large scale. As the number of projects, users, and gateways grows,
further design changes would be needed to handle the increased load; those changes are
outside the scope of this lab.

> Architecture attribution: the design is influenced by the Trello engineering blog.

---

## Architecture

```
                          +---------------------------------------+
                          |              producer                 |
                          |  random project 1..200, 200 msg/s     |
                          |  key = projectId (ordering)           |
                          |  metric: messages_produced_total      |
                          +------------------+--------------------+
                                             |
                                             v
                          +---------------------------------------+
                          |     Kafka topic: project-updates       |
                          |      1 partition, 1 replica           |
                          +------------------+--------------------+
                                             |
                                committed offsets shared by
                                group: socket-master-group
                                             |
                          +------------------v--------------------+
                          |   only the LEADER starts the consumer |
                          +------------------+--------------------+
                                             |
              +------------------------------+-------------------------------+
              |                                                              |
   +----------v-----------+   Redis leader election        +-----------------v---------+
   |   socket-master-1    |<------------------------------>|     socket-master-2       |
   | MASTER_ID=master-1   |  SET socket-master:leader NX EX 5| MASTER_ID=master-2        |
   | active or standby    |  renew every 2 s                 | standby or active         |
   |                      |  Pub/Sub: mapping-updates        |                           |
   | mapping registry     |<------------------------------->| mapping registry          |
   | (hot standby)        |                                  | (hot standby)             |
   +----------+-----------+                                  +-------------+-------------+
              |                                                          |
              |        HTTP fan-out from the active master only          |
              +--------------------------+-------------------------------+
                                         |
        +---------+---------+------------+-----------+---------+---------+
        |         |         |                        |         |         |
        v         v         v                        v         v         v
      ws-1      ws-2      ws-3      ...            ws-8      ws-9      ws-10
   (users    (users    (users                     (users    (users    (users
   1-1000)  1001-2000) 2001-3000)              7001-8000) 8001-9000) 9001-10000)
        |         |         |                        |         |         |
        +---------+---------+------------------------+---------+---------+
                                         |
                                         v
                          +---------------------------------------+
                          |   POST /receive-update  (simulated)   |
                          |   counter: messages_received_total    |
                          |   tag: wsId                           |
                          +------------------+--------------------+
                                             |
                                             v
                          +---------------------------------------+
                          |  Prometheus (5 s scrape) -> Grafana   |
                          | dashboard "Kafka WebSocket Fan-out"   |
                          +---------------------------------------+
```

### Components

| Container | Count | Purpose |
|---|---:|---|
| `producer` | 1 | Generates random `UpdateMessage` JSON and publishes to Kafka at a configurable rate. |
| `kafka` | 1 | Single-node KRaft broker, topic `project-updates` with **1 partition**. |
| `redis` | 1 | Leader lock (`socket-master:leader`) and Pub/Sub channel (`mapping-updates`). |
| `socket-master-1/2` | 2 | Leader election, routing table, Kafka consumption, HTTP fan-out. One active, one hot standby. |
| `websocket-1..10` | 10 | Simulated gateways; each owns 1,000 users, registers subscriptions, counts received updates. |
| `prometheus` | 1 | Scrapes all Spring services every 5 s. |
| `grafana` | 1 | Pre-provisioned datasource and dashboard. |

### Data path

1. Producer picks a random project id (`1..200`), builds
   `{projectId, eventId, timestamp, content}` and sends it with the project id as the
   Kafka record key.
2. Only the **active** master runs the Kafka consumer. Both masters use the consumer
   group `socket-master-group`, so offsets are shared across a failover.
3. The master looks up `projectId -> Set<wsId>` in its in-memory routing table.
4. The original JSON is POSTed to `http://<wsId>:8080/receive-update` for **every**
   interested gateway, in parallel on virtual threads.
5. Each gateway increments `messages_received_total{wsId=...}` and returns `200`.
6. The master increments `messages_forwarded_total` once per successful delivery and
   `messages_dispatched_total` once per Kafka record that reached at least one gateway.

The Docker service names are `websocket-1..10` (used by Prometheus), while each
container has the network **alias** `ws-1..10`. The registered `wsId` is the alias, so the
master's `http://ws-1:8080/...` fan-out resolves inside the compose network.

---

## Quick start

Requirements: Docker Engine with Docker Compose v2, and enough RAM for 13 JVMs
(each capped at `-Xmx256m`; 8 GB+ recommended).

```bash
docker compose up --build -d
```

The first build downloads Maven dependencies, so it can take a few minutes. Watch
startup progress with:

```bash
docker compose ps
docker compose logs -f producer
docker compose logs -f socket-master-1 socket-master-2
```

Startup ordering is enforced by healthchecks and `depends_on`:

1. Kafka and Redis become healthy.
2. Both masters start and elect a leader.
3. The WebSocket services register with **both** masters. Their actuator health stays
   `DOWN` until both registrations succeed.
4. The producer starts only after all 10 gateways are healthy. This prevents traffic
   from being generated before routing tables exist, so the counters start clean.
5. Prometheus starts after all Spring services are healthy; Grafana follows Prometheus.

Open:

- **Grafana:** <http://localhost:3000> — user `admin`, password `admin`.
  The dashboard **Kafka WebSocket Fan-out Lab** is provisioned at
  <http://localhost:3000/d/kafka-websocket-fanout-lab>.
- **Prometheus:** <http://localhost:9090>.
- **Kafka:** `localhost:9092` from the host (external listener); `kafka:9092` inside the
  compose network.
- **Redis:** `localhost:6379`.

Spring service ports are intentionally not published. Use `docker compose exec` for
direct checks (examples below).

---

## Grafana dashboard

The dashboard definition lives at
`grafana/provisioning/dashboards/kafka-websocket-fanout-lab-dashboard.json` and contains exactly the four
required panels:

1. **Producer throughput (msg/s)** — `rate(messages_produced_total[1m])`
2. **Master forwarding throughput (HTTP deliveries/s)** —
   `rate(messages_forwarded_total[1m])`
3. **Receive throughput per WebSocket service (msg/s)** —
   `sum by (wsId) (rate(messages_received_total[1m]))`
4. **Socket master leader (1 = active)** —
   `master_is_leader and on(job, instance) (up == 1)`, drawn as a step chart with one
   series per `master` label. The line that reaches the right edge at `1` is the current
   leader. A master that stops keeps its earlier `1` as failover history until it scrolls
   out of the selected time window, but its line ends at the time it stopped. The legend
   lists names only (no "last value" column), because that column would show the stopped
   master's historical `1` next to the current leader's `1` and look like two active
   leaders.

The dashboard auto-refreshes every 5 s and defaults to the last 15 minutes. The Prometheus
datasource is provisioned with uid `prometheus` and is the default; no manual clicking is
required.

---

## Verifying metrics

### The counters

| Metric | Emitted by | Meaning |
|---|---|---|
| `messages_produced_total` | producer | Kafka records successfully acknowledged by the broker. |
| `messages_dispatched_total` | active master | Kafka records delivered to **at least one** gateway. |
| `messages_forwarded_total` | active master | Successful HTTP deliveries — one increment **per gateway**. |
| `messages_received_total{wsId}` | each gateway | HTTP calls accepted from the master, tagged with the gateway id. |
| `master_is_leader{master}` | both masters | `1` for the lock owner, `0` for the standby. |

The delivery-accuracy invariant is:

```
sum(messages_forwarded_total) == sum(messages_received_total)
```

after in-flight HTTP requests settle (a second or two). This is the primary consistency
check exercised by the lab.

### Why produced and forwarded differ (fan-out)

Every Kafka record is delivered to *every interested* gateway. With 10,000 users and 20
random project subscriptions per user there are 200,000 user/project subscriptions. Each
gateway owns 1,000 users, so it covers:

- 20,000 subscriptions spread over 200 projects → about 100 subscriptions per project, and
- every project is interesting to almost every gateway: the probability that none of a
  gateway's 1,000 users follow a given project is `0.9^1000 ≈ 1.7 × 10^-46`
  (essentially zero).

Therefore a project update fans out to approximately **10 gateways**:

```
produced rate       ≈  200 msg/s
forwarded rate      ≈ 2,000 HTTP deliveries/s
sum(received) rate  ≈ 2,000 msg/s
per-gateway rate    ≈  200 msg/s
```

`messages_dispatched_total` gives the per-record view: `produced == dispatched` when every
project has at least one interested gateway (which is the case here, because the
subscriptions cover all 200 projects). The brief's note that
`produced == forwarded` would only hold for a **1:1** project-to-gateway mapping; with the
required fan-out, `forwarded` is the HTTP delivery count and is about 10× `produced` while
still matching `sum(received)` exactly.

If a project had no subscribers, that record would increase `produced` but neither
`dispatched` nor `forwarded` — that is the "no subscriber" case, and it is expected.

### Prometheus queries

Use the Prometheus UI, or from a shell:

```bash
# Producer rate
curl -sG http://localhost:9090/api/v1/query \
  --data-urlencode 'query=sum(rate(messages_produced_total[1m]))'

# HTTP delivery rate from the active master
curl -sG http://localhost:9090/api/v1/query \
  --data-urlencode 'query=sum(rate(messages_forwarded_total[1m]))'

# Receive rate across all gateways
curl -sG http://localhost:9090/api/v1/query \
  --data-urlencode 'query=sum(rate(messages_received_total[1m]))'

# Cumulative consistency check (should converge)
curl -sG http://localhost:9090/api/v1/query \
  --data-urlencode 'query=sum(messages_forwarded_total)'
curl -sG http://localhost:9090/api/v1/query \
  --data-urlencode 'query=sum(messages_received_total)'

# Average fan-out per consumed record (~10)
curl -sG http://localhost:9090/api/v1/query \
  --data-urlencode 'query=sum(messages_forwarded_total) / sum(messages_dispatched_total)'

# Raw leader gauge. In a range query, a master that was leader before it stopped
# keeps those historical 1s until they scroll out of the time window; for the
# current state prefer the filtered instant query below.
curl -sG http://localhost:9090/api/v1/query \
  --data-urlencode 'query=master_is_leader'

# Leader among targets that are currently up (matches the Grafana panel)
curl -sG http://localhost:9090/api/v1/query \
  --data-urlencode 'query=master_is_leader and on(job, instance) (up == 1)'

# Target liveness (0 means the container is stopped or unreachable)
curl -sG http://localhost:9090/api/v1/query \
  --data-urlencode 'query=up{job="socket-master"}'
```

### Direct service checks

Identify the active master:

```bash
docker compose exec socket-master-1 curl -s localhost:8080/status
docker compose exec socket-master-2 curl -s localhost:8080/status
```

Example response from the leader:

```json
{"masterId":"master-1","leader":true,"consumerRunning":true,
 "registeredWebSocketServices":10,"projectBuckets":200}
```

Check gateway registration health and counters:

```bash
docker compose exec websocket-1 curl -s localhost:8080/actuator/health
docker compose exec websocket-1 curl -s localhost:8080/actuator/prometheus | grep messages_received_total
```

Check the Redis lock and the Pub/Sub subscriber count:

```bash
docker compose exec redis redis-cli get socket-master:leader
docker compose exec redis redis-cli pubsub numsub mapping-updates   # channel + 2 subscribers
```

Check that the Kafka topic really has one partition:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic project-updates
```

---

## Failover experiment

First find the active master (`leader: true`) using the `/status` calls above or the
Grafana leader panel. The example below assumes `master-1` is active.

### Graceful stop (recommended demo)

```bash
docker compose stop socket-master-1
```

What happens:

1. Spring publishes `ContextClosedEvent`; the master stops its Kafka consumer and then
   releases the Redis lock (only if it still owns it).
2. `socket-master-2` checks the lock every 2 s and is promoted on its next tick —
   typically within 2 seconds.
3. The routing table is already present on master-2 (kept warm by the `mapping-updates`
   Pub/Sub channel), so consumption and fan-out resume without a rebuild.
4. In Grafana: the leader panel shows master-1's line ending and master-2 rising to `1`;
   keep the time range wide enough to include the change. The forwarding rate dips
   briefly and then continues, and the per-gateway receive panels keep moving. Master-1's
   earlier `1` stays visible as history before its stop — it is not a second active
   leader. To confirm the current state, check the right edge of the chart, or query
   `up{job="socket-master"}` (master-1 is `0`) or the filtered leader query (only
   master-2 is returned).

Bring it back as a standby:

```bash
docker compose start socket-master-1
```

It comes up with `leader: false`, and the WebSocket services' periodic re-registration
(every 15 s) plus direct registrations repopulate its routing table. Verify with the
`/status` endpoint: `registeredWebSocketServices: 10`, `projectBuckets: 200`.

### Abrupt stop (optional, harder failure)

```bash
docker compose kill socket-master-1
```

The lock is no longer released explicitly, so takeover waits for the 5 s TTL plus the 2 s
election tick. The dead consumer's group membership is also evicted; the consumer is tuned
for this:

- `session.timeout.ms=10000`
- `max.poll.interval.ms=20000` (also bounds the rebalance wait for a dead member)
- `max.poll.records=10`

Expect forwarding to resume within roughly 5–20 seconds; Kafka retains the messages in
the meantime, so nothing is lost. Exactly-once delivery is not claimed: a failover can
redeliver a record (Kafka at-least-once semantics), but a duplicate HTTP delivery
increments both `messages_forwarded_total` and `messages_received_total`, preserving the
consistency invariant.

### Counter caveat on crashes

Counters are process-local. On `SIGKILL` a few increments for requests that were already
delivered can fail to be recorded by the dying master (the HTTP response and the counter
increment are not atomic). For the strict equality check, prefer the graceful stop, or
compare cumulative values after a short settle with the understanding that a crashed
process's last in-flight increments may be missing. The live/graceful behavior is exact.

---

## Configuration

All settings have compose defaults; override them in `docker-compose.yml` or with
environment variables.

| Variable | Service | Default | Description |
|---|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | producer, masters | `kafka:9092` | Kafka bootstrap servers. |
| `PRODUCER_RATE_MS` | producer | `5` | Delay between generated messages (5 ms = 200/s). |
| `MASTER_ID` | masters | `master-1` | Unique id written into the Redis lock and metrics. |
| `REDIS_HOST` / `REDIS_PORT` | masters | `redis` / `6379` | Redis connection. |
| `MASTER_ELECTION_INTERVAL_MS` | masters | `2000` | Election/renewal tick. |
| `MASTER_LOCK_TTL_SECONDS` | masters | `5` | Lock TTL (`SET NX EX`). |
| `MASTER_ELECTION_INITIAL_DELAY_MS` | masters | `2000` | Delay before the first election tick. |
| `MASTER_FORWARD_URL_TEMPLATE` | masters | `http://%s:8080/receive-update` | Fan-out URL, `%s` is the registered `wsId`. |
| `WS_ID` | gateways | `ws-1` | Gateway id; also the network alias used by the master. |
| `USER_RANGE` | gateways | `1-1000` | Inclusive user range owned by this gateway. |
| `MASTER_URLS` | gateways | `http://socket-master-1:8080,http://socket-master-2:8080` | Registration targets. |
| `WS_REGISTRATION_INTERVAL_MS` | gateways | `15000` | Periodic re-registration (also heals a restarted master). |
| `WS_REGISTRATION_INITIAL_DELAY_MS` | gateways | `2000` | Delay before the first registration attempt. |

Spring properties can also be overridden with standard environment variables, for example
`SERVER_PORT` or `SPRING_KAFKA_BOOTSTRAP_SERVERS`.

---

## Design notes

- **One partition is deliberate.** The active master must see the entire stream to build
  the global project → gateway routing decision. The topic therefore caps throughput at
  one partition, which is fine for 200 msg/s and makes ordering trivial.
- **Key = projectId** keeps all events of a project ordered.
- **Leader election is a compare-and-expire lock.** Acquisition uses
  `SET socket-master:leader <MASTER_ID> NX EX 5`; renewal and release are Lua scripts that
  only act when the stored value is still this instance's id. A renewal failure demotes the
  instance and stops its consumer, preventing split-brain forwarding.
- **Same consumer group on both masters.** Offsets are committed to
  `socket-master-group`, so a promoted standby resumes where the old leader stopped. Only
  one consumer is running at a time, so there is no steady-state partition contention.
- **The standby is genuinely hot.** Every `/register` call updates the local table and is
  also published on Redis `mapping-updates`; both masters subscribe and apply the same
  document. A failover needs no state rebuild.
- **Registrations are idempotent and periodic.** Gateways call both masters at startup and
  every 15 s. This heals a master that was restarted (and therefore lost its in-memory
  table) without adding a database.
- **Startup gating keeps counters honest.** A gateway is only healthy after both masters
  accept its registration, and the producer starts only when all gateways are healthy.
- **Fan-out uses virtual threads.** Each delivery is independent with a 500 ms connect and
  1.5 s read timeout; slow or dead gateways cannot block the Kafka listener (parallel
  deliveries, joined before the record is acknowledged).
- **Counters count outcomes, not attempts.** `messages_forwarded_total` increments only for
  a 2xx response, matching what the gateway counted on arrival.
- **Actuator everywhere.** `health,prometheus` are exposed on port 8080 in every Spring
  service; Micrometer exports the counters/gauges with the standard Prometheus naming.

---

## Project layout

```
kafka-websocket-fanout-lab/
├── pom.xml                                  # Maven aggregator, Spring Boot 3.3.5 / Java 21
├── docker-compose.yml                       # Kafka, Redis, 13 Spring services, Prometheus, Grafana
├── .dockerignore
├── .gitignore
├── README.md
├── common/
│   ├── pom.xml
│   └── src/main/java/com/example/fanout/common/
│       ├── LabConstants.java                # topic, Redis key/channel, group id, bounds
│       ├── RegistrationRequest.java         # {wsId, userRange, Map<userId, List<projectId>>}
│       └── UpdateMessage.java               # {projectId, eventId, timestamp, content}
├── producer/
│   ├── Dockerfile
│   ├── pom.xml
│   └── src/main/
│       ├── java/com/example/fanout/producer/
│       │   ├── KafkaTopicConfig.java        # 1-partition NewTopic
│       │   ├── MessageGenerator.java        # @Scheduled KafkaTemplate producer + counter
│       │   └── ProducerApplication.java
│       └── resources/application.yml
├── socket-master/
│   ├── Dockerfile
│   ├── pom.xml
│   └── src/main/
│       ├── java/com/example/fanout/master/
│       │   ├── MasterApplication.java
│       │   ├── config/
│       │   │   ├── KafkaConsumerConfig.java    # shared group, failover-tuned consumer
│       │   │   └── RedisPubSubConfig.java      # mapping-updates subscription
│       │   ├── kafka/
│       │   │   ├── KafkaConsumerManager.java   # start/stop container on promotion/demotion
│       │   │   └── MessageForwarder.java       # HTTP fan-out + counters
│       │   ├── leader/
│       │   │   └── LeaderElector.java          # SET NX EX, Lua renew/release, gauge
│       │   ├── registry/
│       │   │   ├── MappingRegistry.java        # projectId -> Set<wsId>, wsId -> document
│       │   │   ├── MappingSubscriber.java      # applies Pub/Sub updates
│       │   │   └── MappingUpdatePublisher.java # broadcasts registrations
│       │   └── web/
│       │       ├── RegistrationController.java # POST /register
│       │       ├── MasterStatusController.java # GET /status
│       │       └── GlobalExceptionHandler.java
│       └── resources/application.yml
├── websocket-service/
│   ├── Dockerfile
│   ├── pom.xml
│   └── src/main/
│       ├── java/com/example/fanout/websocket/
│       │   ├── WebSocketServiceApplication.java
│       │   ├── plan/SubscriptionPlan.java      # user range -> 20 random projects each
│       │   ├── registration/RegistrationClient.java
│       │   ├── health/RegistrationHealthIndicator.java
│       │   └── web/UpdateReceiverController.java # POST /receive-update + counter
│       └── resources/application.yml
├── prometheus/
│   └── prometheus.yml                       # 5 s scrape of producer, 2 masters, 10 gateways
└── grafana/provisioning/
    ├── datasources/prometheus.yml           # uid=prometheus, default
    └── dashboards/
        ├── dashboards.yml                   # file provider -> /var/lib/grafana/dashboards
        └── kafka-websocket-fanout-lab-dashboard.json  # four required panels
```

---

## Troubleshooting

**`docker compose ps` shows a gateway unhealthy.**
The gateway reports `DOWN` until it has registered with both masters. Check
`docker compose logs websocket-1` and the masters' `/status`. The registration client
retries every 15 s.

**The producer is stuck in `Created` / not starting.**
It waits for all 10 gateways to be healthy by design. Fix the gateways first. This is what
keeps produced/forwarded/received comparable from the first message.

**Grafana shows no data.**
Prometheus only starts after every Spring service is healthy. Check
`docker compose ps` and <http://localhost:9090/targets>. All targets should be `UP`.

**Grafana shows both master-1 and master-2 at `1` after stopping one.**
Check the current state with instant queries: `up{job="socket-master"}` (the stopped
master is `0`) and `master_is_leader and on(job, instance) (up == 1)` (only the running
leader is returned). The step chart still contains master-1's historical `1`s from before
it stopped — that segment is the failover history, and its line ends at the stop time. The
legend intentionally shows names without a "last value" column, because that column would
display the stopped master's last recorded value (`1`) and look like a second active
leader. If you just changed the dashboard file, hard-refresh the browser tab
(`Ctrl+Shift+R`) so it reloads the updated panel definition. If both masters have
`up=1` **and** `master_is_leader=1`, that is a real split-brain — check that they use the
same Redis key and inspect the logs for a lost-lock demotion.

**Host cannot connect to Kafka.**
The broker has two listeners: `PLAINTEXT://kafka:9092` for containers and
`EXTERNAL://localhost:9092` exposed on host port 9092. Host clients should use
`localhost:9092`; containers must use `kafka:9092`.

**Memory pressure.**
Thirteen Spring Boot JVMs each get `-Xmx256m`. Give Docker Desktop/Engine at least 8 GB if
possible. Kafka, Prometheus and Grafana add overhead.

**Clean restart.**
All Spring services are ephemeral; there are no named volumes for them. `docker compose
down` removes the containers and network, but it does **not** remove volumes created by
the images or named volumes — those stay until you pass `-v`. For a completely clean
slate run `docker compose down -v --remove-orphans`. Kafka and Redis data are also
container-local, so the topic and leader lock start fresh. The Prometheus and Grafana
config mounts are host bind mounts (files from this repo) and are never deleted by
Docker.

---

## Useful commands

```bash
# Start / rebuild everything
docker compose up --build -d

# Status of all containers
docker compose ps

# Follow logs
docker compose logs -f producer
docker compose logs -f socket-master-1

# Stop the active master, watch the leader flip, then bring it back
docker compose stop socket-master-1
docker compose start socket-master-1

# Inspect the topic
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic project-updates

# Inspect the leader lock and Pub/Sub subscribers
docker compose exec redis redis-cli get socket-master:leader
docker compose exec redis redis-cli pubsub numsub mapping-updates

# Shut down and remove containers + network (volumes are kept)
docker compose down

# Full cleanup: also remove this project's named/anonymous volumes
docker compose down -v --remove-orphans
```

```text
Expected steady state (approximate, with 200 msg/s and ~10 interested gateways per project):
  producer panel            ~200 msg/s
  forwarding panel         ~2,000 deliveries/s
  per-gateway panels        ~200 msg/s each (sum ≈ forwarding rate)
  master_is_leader          one series at 1, the other at 0
```
