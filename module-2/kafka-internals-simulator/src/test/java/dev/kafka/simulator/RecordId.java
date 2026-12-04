package dev.kafka.simulator;

public record RecordId(String topic,
                       int partition,
                       long offset) {
}
