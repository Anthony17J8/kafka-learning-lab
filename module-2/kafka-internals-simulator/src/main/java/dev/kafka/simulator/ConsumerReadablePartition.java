package dev.kafka.simulator;

import java.util.List;

public interface ConsumerReadablePartition {

    List<SimRecord> read(long offset, int maxRecords, IsolationLevel isolationLevel);

    long visibleEndOffset(IsolationLevel isolationLevel);

    long logStartOffset();
}