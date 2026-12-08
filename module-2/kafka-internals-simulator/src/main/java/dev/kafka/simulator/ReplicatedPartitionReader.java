package dev.kafka.simulator;

import java.util.List;

public final class ReplicatedPartitionReader
        implements ConsumerReadablePartition {

    private final ReplicatedPartition partition;

    public ReplicatedPartitionReader(
            ReplicatedPartition partition
                                    ) {
        if (partition == null) {
            throw new IllegalArgumentException(
                    "partition cannot be null"
            );
        }

        this.partition = partition;
    }

    @Override
    public List<SimRecord> read(
            long offset,
            int maxRecords) {
        return partition.readVisible(offset, maxRecords);
    }

    @Override
    public long visibleEndOffset() {
        return partition.highWatermark();
    }

    @Override
    public long logStartOffset() {
        return partition.logStartOffset();
    }
}