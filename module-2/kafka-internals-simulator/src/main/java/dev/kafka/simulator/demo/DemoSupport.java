package dev.kafka.simulator.demo;

import dev.kafka.simulator.*;

import java.util.List;

final class DemoSupport {

    private DemoSupport() {}

    static ReplicatedPartition newPartition(int id) {
        return new ReplicatedPartition(
                id,
                2,
                50,
                "B1",
                List.of("B1", "B2", "B3"),
                2
        );
    }

    static TransactionalPartition newTxPartition(int id) {
        return new TransactionalPartition(
                id,
                2,
                50,
                "B1",
                List.of("B1", "B2", "B3"),
                2
        );
    }

    static List<Long> offsets(List<SimRecord> records) {
        return records.stream()
                      .map(SimRecord::offset)
                      .toList();
    }

    static void replicateAll(ReplicatedPartition partition) {
        long leaderLeo = partition.leaderLeo();
        partition.replicateTo("B2", leaderLeo);
        partition.replicateTo("B3", leaderLeo);
    }

    static void replicateAll(TransactionalPartition partition) {
        long leaderLeo = partition.leaderLeo();
        partition.replicateTo("B2", leaderLeo);
        partition.replicateTo("B3", leaderLeo);
    }
    // Реализовать replicateAll() для обоих
    // видов Partition.
}