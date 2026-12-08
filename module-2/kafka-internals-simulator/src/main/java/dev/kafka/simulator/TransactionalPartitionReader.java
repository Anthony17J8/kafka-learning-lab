
package dev.kafka.simulator;

import java.util.List;

public final class TransactionalPartitionReader implements ConsumerReadablePartition {

    private final TransactionalPartition partition;

    private final IsolationLevel isolationLevel;

    public TransactionalPartitionReader(
            TransactionalPartition partition,
            IsolationLevel isolationLevel ) {
        if (partition == null) {
            throw new IllegalArgumentException("partition cannot be null");
        }
        if (isolationLevel == null) {
            throw new IllegalArgumentException("isolationLevel cannot be null");
        }
        this.partition = partition;
        this.isolationLevel = isolationLevel;

    }

    @Override
    public List<SimRecord> read(
            long offset,
            int maxRecords
                               ) {
        // Делегировать чтение в partition,
        // передав isolationLevel.
        return partition.read(offset, maxRecords, isolationLevel);
    }

    @Override
    public long visibleEndOffset() {
        // Получить актуальную границу видимости.
        return partition.visibleEndOffset(isolationLevel);
    }

    @Override
    public long logStartOffset() {
        // Делегировать в partition.
        return partition.logStartOffset();
    }
}
