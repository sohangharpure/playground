package com.nsauto.kafkaleader.trades;

import java.util.List;

/** Stands in for a real trade API: there is always exactly one trade after the one you ask for. */
public class SimulatedTradeApi implements TradeApi {

    @Override
    public List<Trade> fetchAfter(long sequence) {
        return List.of(new Trade(sequence + 1));
    }
}
