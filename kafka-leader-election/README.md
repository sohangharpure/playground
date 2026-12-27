# Kafka leader election POC

Runs two instances of an adapter with only one of them active, using nothing but Kafka.

| Module | What it shows |
|---|---|
| `leader-election-library` | `KafkaLeaderElector`: a consumer group on a one-partition topic picks the leader |
| `trades-adapter` | Polls a simulated API. A shared `transactional.id` fences the old leader; checkpoint and output commit together |
| `price-adapter` | Kafka in, Kafka out. The input topic's consumer group is the election; a `transactional.id` per node |

Java 21+, Spring Boot 4, Gradle, Docker.

## Run

```powershell
docker compose up -d --build
```

| Node | Status |
|---|---|
| trades 1 and 2 | http://localhost:8081/leader, http://localhost:8082/leader |
| prices 1 and 2 | http://localhost:8083/leader, http://localhost:8084/leader |

Kill, then freeze, each leader and check the output topics for duplicates and gaps:

```powershell
powershell -ExecutionPolicy Bypass -File scripts/verify-failover.ps1
```

Stop and discard the data:

```powershell
docker compose down -v
```

## Tests (no Docker needed)

```powershell
./gradlew test
```

Known issue: on Windows with JDK 25 the combined run has sometimes hung after the tests finished.
Running one module at a time worked, for example `./gradlew :trades-adapter:test`.

## How it works

```
 adapters.leader (1 partition)
          |
   group "trades-adapter-election"
   node-1: assigned  -> LEADER  -> polls API, publishes output + checkpoint in one transaction
   node-2: nothing   -> standby
```

Each adapter has its own `group.id`, so adapters share the leader topic but are elected independently.
To add a polling adapter: implement `LeaderTask`, expose it as a bean and set `leader-election.adapter`.

## Settings

| Property | Default | Meaning |
|---|---|---|
| `leader-election.adapter` | none | Election name, the same on all nodes |
| `leader-election.site-active` | `true` | `false` keeps a standby site out of the election (`SITE_ACTIVE`) |
| `leader-election.session-timeout` | `10s` | Roughly how long failover takes after a crash |
| `leader-election.topic` | `adapters.leader` | Must have exactly one partition |

## Limits

- Kafka transactions protect Kafka output only. Other side effects (API calls, file moves, database writes) need their own duplicate protection.
- Downstream consumers must use `isolation.level=read_committed`.
- A node cut off from Kafka may keep calling its source until it notices; it cannot commit.
- Cross-site failover and topic mirroring are not part of this POC; only the `SITE_ACTIVE` switch is.
- One broker with replication factor 1, and no security. Not for production.
