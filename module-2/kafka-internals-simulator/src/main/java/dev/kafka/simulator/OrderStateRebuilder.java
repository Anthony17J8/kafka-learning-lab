package dev.kafka.simulator;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public final class OrderStateRebuilder {

    private OrderStateRebuilder() {
    }

    public static Map<Long, String> rebuildState(
            List<SimRecord> records) {
        Map<Long, String> actualState = new HashMap<>();

        for (SimRecord record : records) {
            long orderId = record.orderId();

            if (record.isTombstone()) {
                actualState.remove(orderId);
            } else {
                actualState.put(
                        orderId,
                        record.eventType()
                               );
            }
        }

        return actualState;
    }
}