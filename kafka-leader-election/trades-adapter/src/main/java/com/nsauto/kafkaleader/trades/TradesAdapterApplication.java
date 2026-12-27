package com.nsauto.kafkaleader.trades;

import java.time.Duration;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

import com.nsauto.kafkaleader.election.CheckpointedPublisher;
import com.nsauto.kafkaleader.election.KafkaClientSettings;

@SpringBootApplication
public class TradesAdapterApplication {

    public static void main(String[] args) {
        SpringApplication.run(TradesAdapterApplication.class, args);
    }

    @Bean
    TradeApi tradeApi() {
        return new SimulatedTradeApi();
    }

    @Bean
    CheckpointedPublisher tradesPublisher(KafkaClientSettings kafka, TradeApi api) {
        return new CheckpointedPublisher("trades-adapter", "trades-adapter.checkpoint", kafka,
                new TradesSource(api, "trades.out"), Duration.ofMillis(500));
    }
}
