package com.nsauto.kafkaleader.trades;

public record Trade(long sequence) {

    public String id() {
        return "T-%08d".formatted(sequence);
    }

    public String toJson() {
        return "{\"tradeId\":\"%s\",\"sequence\":%d}".formatted(id(), sequence);
    }
}
