package com.nsauto.kafkaleader.election;

import java.util.function.BooleanSupplier;

/** Work that only the elected leader may run. */
public interface LeaderTask {

    /**
     * Called on a dedicated thread when this instance becomes leader. Return soon after
     * {@code stillLeader} turns false. Calls made in here must have timeouts.
     */
    void run(BooleanSupplier stillLeader) throws Exception;
}
