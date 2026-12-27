package com.nsauto.kafkaleader.trades;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.nsauto.kafkaleader.election.LeaderTask;

/** Polls the trade API while leader. Output and checkpoint are committed in one transaction. */
public class TradesAdapter implements LeaderTask {

    private static final Logger log = LoggerFactory.getLogger(TradesAdapter.class);
    /** The SAME on every node, so that a new leader fences the old one. */
    static final String TRANSACTIONAL_ID = "trades-adapter";

    private final Map<String, Object> producerConfig;
    private final Map<String, Object> consumerConfig;
    private final TradeApi api;
    private final String outputTopic;
    private final String checkpointTopic;

    public TradesAdapter(Map<String, Object> baseProducerConfig, Map<String, Object> baseConsumerConfig,
            TradeApi api, String outputTopic, String checkpointTopic) {
        this.producerConfig = new HashMap<>(baseProducerConfig);
        producerConfig.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, TRANSACTIONAL_ID);
        producerConfig.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, 10_000);
        producerConfig.put(ProducerConfig.ACKS_CONFIG, "all");
        producerConfig.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerConfig.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        this.consumerConfig = new HashMap<>(baseConsumerConfig);
        consumerConfig.remove(ConsumerConfig.GROUP_ID_CONFIG);
        consumerConfig.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        consumerConfig.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        consumerConfig.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfig.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        this.api = api;
        this.outputTopic = outputTopic;
        this.checkpointTopic = checkpointTopic;
    }

    @Override
    public void run(BooleanSupplier stillLeader) throws Exception {
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerConfig)) {
            producer.initTransactions(); // fences the previous leader
            long last = readCheckpoint(); // only after fencing
            log.info("Resuming after sequence {}", last);

            while (stillLeader.getAsBoolean()) {
                List<Trade> trades = api.fetchAfter(last);
                if (!trades.isEmpty()) {
                    producer.beginTransaction();
                    for (Trade trade : trades) {
                        producer.send(new ProducerRecord<>(outputTopic, trade.id(), trade.toJson()));
                    }
                    long next = trades.getLast().sequence();
                    producer.send(new ProducerRecord<>(checkpointTopic, "lastSequence", Long.toString(next)));
                    producer.commitTransaction(); // throws if we have been fenced
                    last = next;
                    log.info("Published up to sequence {}", last);
                }
                Thread.sleep(500);
            }
        }
    }

    long readCheckpoint() {
        TopicPartition partition = new TopicPartition(checkpointTopic, 0);
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerConfig)) {
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            long end = consumer.endOffsets(List.of(partition)).get(partition);
            long last = 0;
            while (consumer.position(partition) < end) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    last = Long.parseLong(record.value());
                }
            }
            return last;
        }
    }
}
