package com.nsauto.kafkaleader.trades;

import java.util.List;

/** The external source. It must return trades in order and be able to replay from a sequence number. */
public interface TradeApi {

    List<Trade> fetchAfter(long sequence);
}
