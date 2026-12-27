# leader-election-library: integration guide

For teams adding single-active behaviour to an **existing** Spring Boot service. Run two or more
instances; only one does the work, and another takes over if it stops.

## 0. Check that it fits

| Requirement | Notes |
|---|---|
| Java 21+ and Spring Boot 4 | The library uses Boot 4 packages and will not work on Boot 3 |
| All instances use the **same** Kafka cluster | With one cluster each, every instance becomes leader |
| Kafka brokers 2.5 or later | Needed for transactions with consumer group fencing |

Then pick your pattern:

| Your component today | Pattern |
|---|---|
| Polls an API or database, publishes to Kafka | **A: CheckpointedPublisher** (recommended) |
| Does something else on its own schedule: files, cache listener, `@Scheduled` job | **B: LeaderTask** |
| Consumes from Kafka and publishes to Kafka | **C: no library needed**, configuration only |
| Only serves inbound requests | Nothing: run active/active |

## 1. Get the topics created

The library never creates topics. Request them before deploying.

| Topic | Partitions | Config | Needed for |
|---|---|---|---|
| `adapters.leader` | **exactly 1** | default | A and B. One topic can serve every adapter |
| `<adapter>.checkpoint` | 1 | `cleanup.policy=compact` | A. One per adapter |

Use replication factor 3 and `min.insync.replicas=2` on a real cluster.

The leader topic's partition count matters: with two partitions, two instances can both lead.
If the topic is missing, every instance stays on standby.

## 2. Get the permissions

For an adapter called `positions-adapter`:

| Resource | Name | Operations | Pattern |
|---|---|---|---|
| Topic | `adapters.leader` | Read, Describe | A, B |
| Group | `positions-adapter-election` | Read | A, B |
| Transactional ID | `positions-adapter` | Write, Describe | A |
| Topic | `positions-adapter.checkpoint` | Read, Write, Describe | A |
| Topic | your output topics | Write, Describe | A |

This list follows from the calls the library makes. It has not been run against a cluster with
ACLs enabled, so confirm it in your first non-production deployment.

## 3. Add the dependency

Publish the library to your internal repository (add a `repositories` block under `publishing` in
`leader-election-library/build.gradle`), or for local development:

```powershell
./gradlew :leader-election-library:publishToMavenLocal
```

Gradle (add `mavenLocal()` to `repositories` for the local build):

```groovy
implementation 'com.nsauto:leader-election-library:0.1.0-SNAPSHOT'
```

Maven:

```xml
<dependency>
    <groupId>com.nsauto</groupId>
    <artifactId>leader-election-library</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
```

## 4. Connect to Kafka

By default the library uses your `spring.kafka.*` properties. If your organisation provides its own
Kafka connection library, hand those properties over with one bean:

```java
@Bean
KafkaClientSettings kafkaClientSettings(YourKafkaLibrary kafka) {   // your library's type
    return new KafkaClientSettings() {
        public Map<String, Object> consumer() { return kafka.consumerProperties(); }
        public Map<String, Object> producer() { return kafka.producerProperties(); }
    };
}
```

`YourKafkaLibrary` and its methods are placeholders. Return the usual client properties
(`bootstrap.servers`, security settings and so on). The library sets the group, serializer,
isolation and transaction settings itself.

**SSL/SASL:** these are ordinary client properties, so they pass through this bean or
`spring.kafka.properties.*`. The POC has not been tested with SSL or SASL.

## 5. Configure

```yaml
leader-election:
  adapter: positions-adapter      # same on every instance, different for every component
  instance-id: ${HOSTNAME:local}  # pod name in OpenShift
  site-active: ${SITE_ACTIVE:true}
```

The library switches itself on only when `leader-election.adapter` is set.

## 6. Move your work behind the leader

**Important:** anything that still starts by itself (`@Scheduled`, `@PostConstruct`,
`ApplicationRunner`, listeners, your own threads) runs on **every** instance. Remove those triggers
and start the work only from one of the patterns below. Define one `LeaderTask` bean per application.

### Pattern A: poll a source and publish

Before:

```java
@Scheduled(fixedDelay = 1000)
void poll() {
    for (Position p : api.fetchAfter(lastSeenInMemory)) {
        kafkaTemplate.send("positions.out", p.id(), p.toJson());
        lastSeenInMemory = p.sequence();
    }
}
```

After:

```java
@Bean
CheckpointedPublisher positions(KafkaClientSettings kafka, PositionApi api) {
    CheckpointedSource source = checkpoint -> {
        long after = checkpoint == null ? 0 : Long.parseLong(checkpoint);
        List<Position> positions = api.fetchAfter(after);
        if (positions.isEmpty()) {
            return CheckpointedSource.Batch.empty();
        }
        return new CheckpointedSource.Batch(
                positions.stream()
                        .map(p -> new ProducerRecord<>("positions.out", p.id(), p.toJson()))
                        .toList(),
                Long.toString(positions.getLast().sequence()));
    };
    return new CheckpointedPublisher("positions-adapter", "positions-adapter.checkpoint",
            kafka, source, Duration.ofSeconds(1));
}
```

- The first argument is the `transactional.id`. Keep it equal to `leader-election.adapter`.
- The checkpoint is any string: a sequence number, timestamp or file name.
- Your source must be able to **re-read from a checkpoint**.
- Records and checkpoint commit together. Do not publish from inside `poll` yourself.
- Give external calls timeouts. A task that does not stop within 30 seconds ends the process.

### Pattern B: any other work

```java
@Bean
LeaderTask fileAdapter(FileProcessor files) {
    return stillLeader -> {
        while (stillLeader.getAsBoolean()) {
            files.processNextFile();
            Thread.sleep(1000);
        }
    };
}
```

For a listener or subscription, start it at the top of the task, wait while `stillLeader` is true,
and stop it in a `finally` block.

Here the library only chooses the leader. A frozen leader can resume and repeat work, so file moves,
database writes and API calls need their own duplicate protection.

### Pattern C: Kafka in, Kafka out

The input topic's consumer group already gives one active instance **if the topic has one
partition**. See the `price-adapter` module:

```yaml
spring:
  kafka:
    consumer:
      group-id: price-adapter                 # same on every instance
      enable-auto-commit: false
      isolation-level: read_committed
    producer:
      transaction-id-prefix: price-adapter-${HOSTNAME}-   # different on every instance
      acks: all
```

- Publish with `KafkaTemplate` inside the `@KafkaListener`; offsets then join the transaction.
- Set `autoStartup` from your site flag.
- Add an `AfterRollbackProcessor` bean that retries without limit, or failing records are skipped
  after a few attempts.
- Permissions: Read on the input topic and group, Write on the output topic, and Write on the
  transactional ID **prefix**.

## 7. Deploy

- Run at least two replicas, ideally on different nodes (pod anti-affinity).
- Set `SITE_ACTIVE=false` in the standby site and restart to apply a change.
- Allow the process to restart: after a failure or fencing it exits on purpose.
- Downstream consumers must use `isolation.level=read_committed`.

## 8. Verify

1. `GET /leader` on each instance (web applications only): exactly one returns `"leader": true`.
2. Kill the leader. Another takes over after about 10 seconds.
3. Freeze the leader for more than 10 seconds (`docker pause`, or suspend the process), then resume
   it. It must not publish duplicates.
4. Check the output for duplicates and gaps by business key.

## Settings

| Property | Default | Meaning |
|---|---|---|
| `leader-election.adapter` | none | Election name; enables the library |
| `leader-election.topic` | `adapters.leader` | Election topic |
| `leader-election.instance-id` | `local` | Name shown in logs and `/leader` |
| `leader-election.site-active` | `true` | `false` keeps this instance out of the election |
| `leader-election.session-timeout` | `10s` | Roughly the failover time after a crash |
| `leader-election.heartbeat-interval` | `3s` | Keep at a third of the session timeout or less |

The session timeout must lie within the broker's `group.min.session.timeout.ms` and
`group.max.session.timeout.ms`.

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| No instance leads | Leader topic missing, no permission on it, or `site-active` is false |
| Two instances lead | Leader topic has more than one partition, or they use different clusters |
| `ProducerFencedException`, then restart | A newer leader took over: expected after a freeze |
| `TransactionalIdAuthorizationException` | Missing permission on the transactional ID |
| Consumers see no records or lag behind | An open transaction, or no permission to write |
| Application ignores the library | `leader-election.adapter` not set, or no `LeaderTask` bean |
