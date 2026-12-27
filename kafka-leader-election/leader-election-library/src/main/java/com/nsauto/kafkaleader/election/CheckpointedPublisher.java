package com.nsauto.kafkaleader.election;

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

/**
 * Ready-made {@link LeaderTask} for adapters that poll a source: fences the previous leader, resumes
 * from the checkpoint, and commits each batch and its checkpoint in one Kafka transaction.
 */
public class CheckpointedPublisher implements LeaderTask {

    private static final Logger log = LoggerFactory.getLogger(CheckpointedPublisher.class);

    private final Map<String, Object> producerConfig;
    private final Map<String, Object> consumerConfig;
    private final String checkpointTopic;
    private final CheckpointedSource source;
    private final Duration pollInterval;

    /**
     * @param adapter         used as the transactional.id, so it is the same on every node
     * @param checkpointTopic compacted, one partition, one per adapter
     */
    public CheckpointedPublisher(String adapter, String checkpointTopic, KafkaClientSettings settings,
            CheckpointedSource source, Duration pollInterval) {
        this.producerConfig = new HashMap<>(settings.producer());
        producerConfig.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, adapter);
        producerConfig.put(ProducerConfig.TRANSACTION_TIMEOUT_CONFIG, 10_000);
        producerConfig.put(ProducerConfig.ACKS_CONFIG, "all");
        producerConfig.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerConfig.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        this.consumerConfig = new HashMap<>(settings.consumer());
        consumerConfig.remove(ConsumerConfig.GROUP_ID_CONFIG);
        consumerConfig.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        consumerConfig.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        consumerConfig.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerConfig.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        this.checkpointTopic = checkpointTopic;
        this.source = source;
        this.pollInterval = pollInterval;
    }

    @Override
    public void run(BooleanSupplier stillLeader) throws Exception {
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerConfig)) {
            producer.initTransactions(); // fences the previous leader
            String checkpoint = readCheckpoint(); // only after fencing
            log.info("Resuming from checkpoint {}", checkpoint);

            while (stillLeader.getAsBoolean()) {
                CheckpointedSource.Batch batch = source.poll(checkpoint);
                if (!batch.records().isEmpty() || batch.checkpoint() != null) {
                    producer.beginTransaction();
                    batch.records().forEach(producer::send);
                    if (batch.checkpoint() != null) {
                        producer.send(new ProducerRecord<>(checkpointTopic, "checkpoint", batch.checkpoint()));
                    }
                    producer.commitTransaction(); // throws if we have been fenced
                    if (batch.checkpoint() != null) {
                        checkpoint = batch.checkpoint();
                    }
                    log.info("Published {} records, checkpoint {}", batch.records().size(), checkpoint);
                }
                Thread.sleep(pollInterval);
            }
        }
    }

    private String readCheckpoint() {
        TopicPartition partition = new TopicPartition(checkpointTopic, 0);
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerConfig)) {
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            long end = consumer.endOffsets(List.of(partition)).get(partition);
            String last = null;
            while (consumer.position(partition) < end) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    last = record.value();
                }
            }
            return last;
        }
    }
}
