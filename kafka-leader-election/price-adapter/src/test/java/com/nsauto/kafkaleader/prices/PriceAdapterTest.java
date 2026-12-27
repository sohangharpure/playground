package com.nsauto.kafkaleader.prices;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;

@DirtiesContext
@SpringBootTest(properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
@EmbeddedKafka(partitions = 1, topics = { "prices.in", "prices.out" }, brokerProperties = {
        "transaction.state.log.replication.factor=1", "transaction.state.log.min.isr=1" })
class PriceAdapterTest {

    @Autowired
    KafkaTemplate<String, String> template;

    @Autowired
    EmbeddedKafkaBroker broker;

    @Test
    void publishesEachPriceAndCommitsTheOffsetInTheSameTransaction() throws Exception {
        template.executeInTransaction(t -> {
            for (int i = 1; i <= 3; i++) {
                t.send("prices.in", "EURUSD", "price-" + i);
            }
            return null;
        });

        List<String> published = new ArrayList<>();
        Map<String, Object> config = Map.of("bootstrap.servers", broker.getBrokersAsString(),
                "group.id", "verify", "auto.offset.reset", "earliest", "isolation.level", "read_committed");
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of("prices.out"));
            for (int i = 0; i < 40 && published.size() < 3; i++) {
                consumer.poll(Duration.ofMillis(500)).forEach(r -> published.add(r.value()));
            }
        }
        assertThat(published).containsExactly("price-1|enriched-by=local", "price-2|enriched-by=local",
                "price-3|enriched-by=local");

        Thread.sleep(1000);
        OffsetAndMetadata committed = KafkaTestUtils.getCurrentOffset(broker.getBrokersAsString(),
                "price-adapter", "prices.in", 0);
        assertThat(committed.offset()).isEqualTo(3);
    }
}
