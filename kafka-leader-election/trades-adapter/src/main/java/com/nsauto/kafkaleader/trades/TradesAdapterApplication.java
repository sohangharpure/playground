package com.nsauto.kafkaleader.trades;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;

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
    TradesAdapter tradesAdapter(KafkaProperties kafka, TradeApi api) {
        return new TradesAdapter(kafka.buildProducerProperties(), kafka.buildConsumerProperties(), api,
                "trades.out", "trades-adapter.checkpoint");
    }
}
