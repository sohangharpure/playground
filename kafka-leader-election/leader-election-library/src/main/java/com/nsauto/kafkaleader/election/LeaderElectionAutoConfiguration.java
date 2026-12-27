package com.nsauto.kafkaleader.election;

import java.util.Map;

import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@AutoConfiguration(after = KafkaAutoConfiguration.class)
@ConditionalOnProperty("leader-election.adapter")
@EnableConfigurationProperties({ LeaderElectionProperties.class, KafkaProperties.class })
public class LeaderElectionAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    KafkaClientSettings kafkaClientSettings(KafkaProperties kafka) {
        return new KafkaClientSettings() {
            @Override
            public Map<String, Object> consumer() {
                return kafka.buildConsumerProperties();
            }

            @Override
            public Map<String, Object> producer() {
                return kafka.buildProducerProperties();
            }
        };
    }

    @Bean
    KafkaLeaderElector kafkaLeaderElector(KafkaClientSettings kafka, LeaderElectionProperties properties,
            LeaderTask task) {
        return new KafkaLeaderElector(kafka.consumer(), properties, task, failure -> {
            LoggerFactory.getLogger(KafkaLeaderElector.class)
                    .error("Leader failed, ending the process so that it restarts cleanly", failure);
            // halt, not exit: shutdown hooks would wait on the very thread that is failing
            Runtime.getRuntime().halt(1);
        });
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnWebApplication
    @ConditionalOnClass(name = "org.springframework.web.bind.annotation.RestController")
    static class StatusEndpoint {

        @Bean
        LeaderStatusController leaderStatusController(KafkaLeaderElector elector,
                LeaderElectionProperties properties) {
            return new LeaderStatusController(elector, properties);
        }
    }
}
