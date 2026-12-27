package com.nsauto.kafkaleader.trades;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.LongStream;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

class TradesAdapterTest {

    static EmbeddedKafkaKraftBroker broker;

    @BeforeAll
    static void startBroker() {
        broker = new EmbeddedKafkaKraftBroker(1, 1, "trades.out", "trades-adapter.checkpoint", "fence.test");
        broker.brokerProperty("transaction.state.log.replication.factor", "1");
        broker.brokerProperty("transaction.state.log.min.isr", "1");
        broker.afterPropertiesSet();
    }

    @AfterAll
    static void stopBroker() {
        broker.destroy();
    }

    @Test
    void aNewLeaderResumesFromTheCheckpointWithoutGapsOrDuplicates() throws Exception {
        TradesAdapter adapter = new TradesAdapter(config(), config(), new SimulatedTradeApi(),
                "trades.out", "trades-adapter.checkpoint");

        runFor(adapter, 3); // first leader
        runFor(adapter, 3); // its successor

        List<String> published = new ArrayList<>();
        Map<String, Object> config = Map.of("bootstrap.servers", broker.getBrokersAsString(),
                "group.id", "verify", "auto.offset.reset", "earliest", "isolation.level", "read_committed");
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of("trades.out"));
            for (int i = 0; i < 20; i++) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    published.add(record.key());
                }
            }
        }
        assertThat(published).containsExactlyElementsOf(
                LongStream.rangeClosed(1, 6).mapToObj(n -> new Trade(n).id()).toList());
    }

    @Test
    void theOldLeaderCannotCommitOnceTheNewOneHasStarted() {
        try (KafkaProducer<String, String> old = producer(); KafkaProducer<String, String> successor = producer()) {
            old.initTransactions();
            old.beginTransaction();
            old.send(new ProducerRecord<>("fence.test", "k", "stale"));

            successor.initTransactions();

            assertThatThrownBy(old::commitTransaction).isInstanceOf(ProducerFencedException.class);
        }
    }

    private static void runFor(TradesAdapter adapter, int trades) throws Exception {
        AtomicInteger checks = new AtomicInteger();
        adapter.run(() -> checks.getAndIncrement() < trades);
    }

    private static Map<String, Object> config() {
        return Map.of("bootstrap.servers", broker.getBrokersAsString());
    }

    private static KafkaProducer<String, String> producer() {
        return new KafkaProducer<>(Map.of("bootstrap.servers", broker.getBrokersAsString(),
                "transactional.id", TradesAdapter.TRANSACTIONAL_ID), new StringSerializer(), new StringSerializer());
    }
}
