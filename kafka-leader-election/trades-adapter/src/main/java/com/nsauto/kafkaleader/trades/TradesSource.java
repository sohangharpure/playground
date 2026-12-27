package com.nsauto.kafkaleader.trades;

import java.util.List;

import org.apache.kafka.clients.producer.ProducerRecord;

import com.nsauto.kafkaleader.election.CheckpointedSource;

/** All the trades adapter has to write: fetch after the checkpoint and map to records. */
public class TradesSource implements CheckpointedSource {

    private final TradeApi api;
    private final String outputTopic;

    public TradesSource(TradeApi api, String outputTopic) {
        this.api = api;
        this.outputTopic = outputTopic;
    }

    @Override
    public Batch poll(String checkpoint) {
        List<Trade> trades = api.fetchAfter(checkpoint == null ? 0 : Long.parseLong(checkpoint));
        if (trades.isEmpty()) {
            return Batch.empty();
        }
        return new Batch(
                trades.stream().map(t -> new ProducerRecord<>(outputTopic, t.id(), t.toJson())).toList(),
                Long.toString(trades.getLast().sequence()));
    }
}
