package com.nsauto.kafkaleader.prices;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Kafka in, Kafka out. The input topic has one partition, so the consumer group gives one active
 * instance. The listener container runs this in a Kafka transaction and adds the consumer offsets
 * to it, so a node that has lost the partition cannot commit.
 */
@Component
public class PriceListener {

    private static final Logger log = LoggerFactory.getLogger(PriceListener.class);

    private final KafkaTemplate<String, String> kafka;
    private final String instanceId;

    public PriceListener(KafkaTemplate<String, String> kafka, @Value("${adapter.instance-id}") String instanceId) {
        this.kafka = kafka;
        this.instanceId = instanceId;
    }

    @KafkaListener(id = "price-adapter", topics = "prices.in", autoStartup = "${adapter.site-active}")
    public void onPrice(ConsumerRecord<String, String> price) {
        kafka.send("prices.out", price.key(), price.value() + "|enriched-by=" + instanceId);
        log.info("Published {} {}", price.key(), price.value());
    }
}
