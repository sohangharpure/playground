# Kafka leader election POC

Runs two instances of an adapter with only one of them active, using nothing but Kafka.

**Adding this to your own service? Read the [integration guide](leader-election-library/README.md).**

## Modules

| Module | What it is |
|---|---|
| `leader-election-library` | The reusable part: elector, `LeaderTask`, `CheckpointedPublisher`, `/leader` endpoint |
| `trades-adapter` | Example: polls a simulated API using the library |
| `price-adapter` | Example: Kafka in, Kafka out, using configuration only |

## How it works

```
                 adapters.leader (1 partition, stays empty)
                          |
              group "trades-adapter-election"
              /                           \
   node-1: holds partition 0        node-2: holds nothing
   LEADER                           standby
     |
     +-- polls source
     +-- transaction: output records + checkpoint
```

- Kafka gives the partition to one group member, which is the leader.
- If the leader stops heartbeating, the partition moves to the other node.
- The new leader calls `initTransactions()` with the same `transactional.id`, which stops the old one
  from committing, then resumes from the checkpoint.

## Run in Docker

```powershell
docker compose up -d --build
```

| Node | Status |
|---|---|
| trades 1 and 2 | http://localhost:8081/leader, http://localhost:8082/leader |
| prices 1 and 2 | http://localhost:8083/leader, http://localhost:8084/leader |

Stop and discard the data:

```powershell
docker compose down -v
```

## Run against a real Kafka cluster

1. Have the topics created (never by the application):

   | Topic | Partitions | Config |
   |---|---|---|
   | `adapters.leader` | exactly 1 | default |
   | `trades-adapter.checkpoint` | 1 | `cleanup.policy=compact` |
   | `trades.out` | as needed | |
   | `prices.in` | 1 | |
   | `prices.out` | as needed | |

   Use replication factor 3 and `min.insync.replicas=2`. Brokers need
   `transaction.state.log.replication.factor=3` and `min.isr=2`, which are the Kafka defaults.

2. Get permissions: see [step 2 of the guide](leader-election-library/README.md#2-get-the-permissions).

3. Supply the connection. Normally your connection library does this through a `KafkaClientSettings`
   bean (`trades-adapter`) or Spring Kafka configuration (`price-adapter`). Without one, set
   `KAFKA_BOOTSTRAP` and any `spring.kafka.properties.*` your cluster needs.

   **SSL/SASL has not been tested.** It should need only the usual client properties.

4. Build and start two instances, each in its own terminal:

```powershell
./gradlew bootJar
```

```powershell
$env:KAFKA_BOOTSTRAP='your-broker:9092'; $env:INSTANCE_ID='node-1'; $env:SERVER_PORT='8081'; java -jar trades-adapter/build/libs/trades-adapter-0.1.0-SNAPSHOT.jar
```

```powershell
$env:KAFKA_BOOTSTRAP='your-broker:9092'; $env:INSTANCE_ID='node-2'; $env:SERVER_PORT='8082'; java -jar trades-adapter/build/libs/trades-adapter-0.1.0-SNAPSHOT.jar
```

   `price-adapter` starts the same way, with its own jar and ports.

## Test

### Automated, no Docker needed

```powershell
./gradlew :leader-election-library:test
```

```powershell
./gradlew :price-adapter:test
```

They cover: one leader and takeover, the inactive site, resuming from a checkpoint, fencing, and the
Kafka in/out transaction. `./gradlew test` runs everything, but on Windows with JDK 25 the combined
run has sometimes hung after the tests finished.

### Failover in Docker

```powershell
powershell -ExecutionPolicy Bypass -File scripts/verify-failover.ps1
```

Takes about four minutes. It kills, then freezes, each leader and checks both output topics for
duplicates and gaps.

### Failover on a real cluster

The script relies on Docker, so do the same by hand:

| Step | Expected |
|---|---|
| Call `/leader` on both instances | Exactly one is leader |
| Stop the leader process | The other leads within about 10 seconds and resumes from the checkpoint |
| Restart it | It rejoins; there is still one leader |
| Suspend the leader for 30 seconds, then resume | The other takes over; the old one publishes nothing new and may exit |
| Read `trades.out` with `--isolation-level read_committed` | Sequence numbers have no duplicates or gaps |
| Start with `SITE_ACTIVE=false` | No instance leads |

## Limits

- Kafka transactions protect Kafka output only, not API calls, file moves or database writes.
- A node cut off from Kafka may keep calling its source until it notices; it cannot commit.
- In `price-adapter`, leadership can move back to a restarted node, which adds one handover.
- Cross-site failover and topic mirroring are not included; only the `SITE_ACTIVE` switch is.
- The Docker setup is one broker, replication factor 1 and no security. Not for production.
