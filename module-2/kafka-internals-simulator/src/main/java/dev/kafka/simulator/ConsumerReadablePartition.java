package dev.kafka.simulator;

import java.util.List;

/**
 * Consumer-facing view of a partition.
 * <p>
 * Implementations expose records according to
 * their configured visibility policy.
 * <p>
 * This contract assumes single-threaded execution.
 */
public interface ConsumerReadablePartition {

    /**
     * Returns visible records starting from the
     * requested offset, inclusive.
     * <p>
     * Records are returned in increasing offset order.
     * All returned offsets are below visibleEndOffset().
     * <p>
     * If fewer than maxRecords records are returned,
     * the available visible range is exhausted.
     * <p>
     * Missing offsets are skipped.
     *
     * @param offset     starting offset
     * @param maxRecords maximum number of visible records
     * @return an immutable list of visible records
     * @throws IllegalArgumentException  if offset is negative
     *                                   or maxRecords is not positive
     * @throws OffsetOutOfRangeException if offset is below
     *                                   logStartOffset()
     */
    List<SimRecord> read(long offset, int maxRecords);

    /**
     * Returns the exclusive upper boundary
     * of the visible log.
     */
    long visibleEndOffset();

    /**
     * Returns the inclusive lower boundary
     * of the available log.
     */
    long logStartOffset();
}