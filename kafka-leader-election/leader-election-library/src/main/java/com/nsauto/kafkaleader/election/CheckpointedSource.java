package com.nsauto.kafkaleader.election;

import java.util.List;

import org.apache.kafka.clients.producer.ProducerRecord;

/** The part an adapter writes: read from the external system, starting after a checkpoint. */
@FunctionalInterface
public interface CheckpointedSource {

    /**
     * @param records    what to publish
     * @param checkpoint where to resume after these records, or null to leave it unchanged
     */
    record Batch(List<ProducerRecord<String, String>> records, String checkpoint) {

        public static Batch empty() {
            return new Batch(List.of(), null);
        }
    }

    /**
     * @param checkpoint the last committed checkpoint, or null on the first ever run
     */
    Batch poll(String checkpoint) throws Exception;
}
