package com.nsauto.kafkaleader.election;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

class KafkaLeaderElectorTest {

    static EmbeddedKafkaBroker broker;

    @BeforeAll
    static void startBroker() {
        broker = new EmbeddedKafkaKraftBroker(1, 1, "adapters.leader");
        broker.afterPropertiesSet();
    }

    @AfterAll
    static void stopBroker() {
        broker.destroy();
    }

    @Test
    void onlyOneNodeLeadsAndTheStandbyTakesOver() throws Exception {
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        KafkaLeaderElector node1 = elector("node-1", true, failures);
        KafkaLeaderElector node2 = elector("node-2", true, failures);
        try {
            node1.start();
            await(node1::isLeader);
            node2.start();
            Thread.sleep(5000);
            assertThat(node1.isLeader()).isTrue();
            assertThat(node2.isLeader()).isFalse();

            node1.stop();
            await(node2::isLeader);
            assertThat(node1.isLeader()).isFalse();
            assertThat(failures).isEmpty();
        } finally {
            node1.stop();
            node2.stop();
        }
    }

    @Test
    void inactiveSiteNeverJoins() {
        KafkaLeaderElector elector = elector("node-1", false, new CopyOnWriteArrayList<>());
        elector.start();
        assertThat(elector.isRunning()).isFalse();
        assertThat(elector.isLeader()).isFalse();
    }

    private static KafkaLeaderElector elector(String node, boolean siteActive, List<Throwable> failures) {
        LeaderElectionProperties properties = new LeaderElectionProperties("test-adapter", "adapters.leader",
                node, siteActive, Duration.ofSeconds(6), Duration.ofSeconds(1));
        LeaderTask idle = stillLeader -> {
            while (stillLeader.getAsBoolean()) {
                Thread.sleep(50);
            }
        };
        return new KafkaLeaderElector(Map.of("bootstrap.servers", broker.getBrokersAsString()),
                properties, idle, failures::add);
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as("timed out").isLessThan(deadline);
            Thread.sleep(100);
        }
    }
}
