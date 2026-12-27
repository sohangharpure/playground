package com.nsauto.kafkaleader.prices;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.listener.AfterRollbackProcessor;
import org.springframework.kafka.listener.DefaultAfterRollbackProcessor;
import org.springframework.util.backoff.FixedBackOff;

@SpringBootApplication
public class PriceAdapterApplication {

    public static void main(String[] args) {
        SpringApplication.run(PriceAdapterApplication.class, args);
    }

    /** By default a failing record is skipped after a few attempts. For prices we keep retrying instead. */
    @Bean
    AfterRollbackProcessor<Object, Object> afterRollbackProcessor() {
        return new DefaultAfterRollbackProcessor<>(new FixedBackOff(1000, FixedBackOff.UNLIMITED_ATTEMPTS));
    }
}
