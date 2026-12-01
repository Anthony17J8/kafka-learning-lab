package dev.kafka.simulator;

public record SimRecord(int partition,
                        long offset,
                        long orderId,
                        String eventType) {

    public boolean isTombstone() {
        return eventType == null;
    }
}
