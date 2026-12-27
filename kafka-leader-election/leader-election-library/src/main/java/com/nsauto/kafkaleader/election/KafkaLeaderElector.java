package com.nsauto.kafkaleader.election;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/**
 * Elects one leader per adapter: every node joins the same consumer group on a topic
 * with one partition, and whoever is assigned that partition runs the {@link LeaderTask}.
 */
public class KafkaLeaderElector implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(KafkaLeaderElector.class);
    private static final Duration WORKER_STOP_TIMEOUT = Duration.ofSeconds(30);

    private final Map<String, Object> consumerConfig;
    private final LeaderElectionProperties properties;
    private final LeaderTask task;
    private final Consumer<Throwable> onFailure;

    private volatile boolean running;
    private volatile boolean leader;
    private KafkaConsumer<byte[], byte[]> consumer;
    private Thread pollThread;
    private Thread worker;

    public KafkaLeaderElector(Map<String, Object> baseConsumerConfig, LeaderElectionProperties properties,
            LeaderTask task, Consumer<Throwable> onFailure) {
        Map<String, Object> config = new HashMap<>(baseConsumerConfig);
        config.put(ConsumerConfig.GROUP_ID_CONFIG, properties.adapter() + "-election");
        config.put(ConsumerConfig.GROUP_PROTOCOL_CONFIG, "classic");
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, (int) properties.sessionTimeout().toMillis());
        config.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, (int) properties.heartbeatInterval().toMillis());
        config.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, CooperativeStickyAssignor.class.getName());
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        this.consumerConfig = config;
        this.properties = properties;
        this.task = task;
        this.onFailure = onFailure;
    }

    public boolean isLeader() {
        return leader;
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        if (!properties.siteActive()) {
            log.warn("Site is not active: {} will not join the election", properties.adapter());
            return;
        }
        consumer = new KafkaConsumer<>(consumerConfig);
        running = true;
        pollThread = new Thread(this::pollLoop, properties.adapter() + "-election");
        pollThread.start();
    }

    private void pollLoop() {
        try {
            consumer.subscribe(List.of(properties.topic()), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    if (!partitions.isEmpty()) {
                        startWorker();
                    }
                }

                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    if (!partitions.isEmpty()) {
                        stopWorker();
                    }
                }
            });
            while (running) {
                consumer.poll(Duration.ofMillis(500));
            }
        } catch (WakeupException e) {
            if (running) {
                onFailure.accept(e);
            }
        } catch (RuntimeException e) {
            onFailure.accept(e);
        } finally {
            stopWorker();
            consumer.close(); // leaves the group, so a standby takes over quickly
        }
    }

    private void startWorker() {
        log.info("{} is now LEADER for {}", properties.instanceId(), properties.adapter());
        leader = true;
        worker = new Thread(() -> {
            try {
                task.run(() -> leader);
            } catch (Throwable t) {
                // A leader that cannot work must not keep the partition.
                onFailure.accept(t);
            }
        }, properties.adapter() + "-leader");
        worker.start();
    }

    private void stopWorker() {
        leader = false;
        if (worker == null) {
            return;
        }
        log.info("{} is standing down for {}", properties.instanceId(), properties.adapter());
        try {
            if (!worker.join(WORKER_STOP_TIMEOUT)) {
                onFailure.accept(new IllegalStateException("Leader task did not stop in time"));
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        worker = null;
    }

    @Override
    public synchronized void stop() {
        if (!running) {
            return;
        }
        running = false;
        consumer.wakeup();
        try {
            pollThread.join(WORKER_STOP_TIMEOUT.plusSeconds(5));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
