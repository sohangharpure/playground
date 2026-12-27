package com.nsauto.kafkaleader.election;

import java.util.Map;

/**
 * Where the library gets its Kafka connection settings. The default reads {@code spring.kafka.*}.
 * If your organisation has its own connection library, declare a bean of this type that returns
 * the client properties it provides.
 */
public interface KafkaClientSettings {

    Map<String, Object> consumer();

    Map<String, Object> producer();
}
