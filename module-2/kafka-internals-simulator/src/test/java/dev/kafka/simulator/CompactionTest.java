package dev.kafka.simulator;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class CompactionTest {

    @Test
    void shouldKeepLatestValueForEachKey() {
        PartitionLog log = newLog();

        log.appendAt(101, "CREATED", 1000); // 0
        log.appendAt(102, "CREATED", 1000); // 1

        log.appendAt(101, "PAID", 2000);    // 2
        log.appendAt(103, "CREATED", 2000); // 3

        log.appendAt(102, "PAID", 3000);    // 4

        int removed = log.compactClosedSegments(4000, 1000);

        assertEquals(2, removed);
        assertEquals(5, log.nextOffset());
        assertEquals(0, log.logStartOffset());

        assertEquals(
                List.of(2L, 3L, 4L),
                offsets(log.readFrom(0, 10))
                    );

        assertEquals(3, log.segments().size());
        assertEquals(0, log.segments().getFirst().size());
    }


    @Test
    void shouldNeverCompactActiveSegment() {
        PartitionLog log = newLog();

        log.appendAt(101, "A", 1000); // 0
        log.appendAt(102, "B", 1000); // 1

        log.appendAt(101, "C", 2000); // 2
        log.appendAt(101, "D", 2000); // 3

        LogSegment activeBefore = log.segments().getLast();

        int removed = log.compactClosedSegments(3000, 1000);

        assertEquals(1, removed);

        assertEquals(
                List.of(1L, 2L, 3L),
                offsets(log.readFrom(0, 10))
                    );

        assertSame(
                activeBefore,
                log.segments().getLast()
                  );

        assertEquals(
                List.of(2L, 3L),
                offsets(log.segments().getLast().records())
                    );
    }

    @Test
    void shouldKeepUnexpiredTombstone() {
        PartitionLog log = newLog();

        log.appendAt(101, "CREATED", 500);

        SimRecord tombstone =
                log.appendTombstoneAt(101, 1000);

        log.appendAt(102, "CREATED", 1500);

        assertTrue(tombstone.isTombstone());
        assertNull(tombstone.eventType());
        assertEquals(1, tombstone.offset());

        int removed =
                log.compactClosedSegments(2500, 2000);

        assertEquals(1, removed);

        List<SimRecord> records = log.readFrom(0, 10);

        assertEquals(
                List.of(1L, 2L),
                offsets(records)
                    );

        assertTrue(records.getFirst().isTombstone());

        assertEquals(
                24,
                log.segments().getFirst().sizeBytes()
                    );

        assertEquals(
                1000,
                log.segments().getFirst().maxTimestampMs()
                    );
    }

    @Test
    void shouldRemoveExpiredTombstoneWithoutResurrection() {
        PartitionLog log = newLog();

        log.appendAt(101, "CREATED", 500);
        log.appendTombstoneAt(101, 1000);
        log.appendAt(102, "PAID", 1500);

        // Первый проход удаляет старое значение.
        assertEquals(
                1,
                log.compactClosedSegments(2500, 2000)
                    );

        // Второй проход: срок Tombstone истёк.
        assertEquals(
                1,
                log.compactClosedSegments(3000, 2000)
                    );

        assertEquals(
                List.of(2L),
                offsets(log.readFrom(0, 10))
                    );

        assertEquals(0, log.logStartOffset());
        assertEquals(3, log.nextOffset());

        assertEquals(
                0,
                log.segments().getFirst().size()
                    );

        assertEquals(
                0,
                log.segments().getFirst().sizeBytes()
                    );

        assertTrue(
                log.segments().getFirst()
                   .indexEntries().isEmpty()
                  );

        assertEquals(
                -1,
                log.segments().getFirst().maxTimestampMs()
                    );
    }

    @Test
    void shouldRebuildSparseIndexAfterCompaction() {
        PartitionLog log = new PartitionLog(0, 4, 50);

        log.appendAt(101, "A", 1000);          // 0
        log.appendAt(102, "X".repeat(30), 1100); // 1
        log.appendAt(103, "B", 1200);          // 2
        log.appendAt(104, "CC", 1300);         // 3

        log.appendAt(101, "D", 2000);          // 4

        LogSegment original = log.segments().getFirst();

        assertEquals(
                List.of(
                        new IndexEntry(0, 0),
                        new IndexEntry(2, 79)
                       ),
                original.indexEntries()
                    );

        assertEquals(
                1,
                log.compactClosedSegments(3000, 1000)
                    );

        LogSegment cleaned =
                log.segments().getFirst();

        assertNotSame(original, cleaned);
        assertEquals(0, cleaned.baseOffset());
        assertEquals(105, cleaned.sizeBytes());
        assertEquals(1300, cleaned.maxTimestampMs());

        assertEquals(
                List.of(
                        new IndexEntry(1, 0),
                        new IndexEntry(2, 54)
                       ),
                cleaned.indexEntries()
                    );

        ReadResult result =
                log.readFromWithStats(2, 2);

        assertEquals(
                List.of(2L, 3L),
                offsets(result.records())
                    );

        assertEquals(2, result.scannedRecords());

        // Исходный сегмент при построении
        // нового сегмента не изменён.
        assertEquals(4, original.size());
        assertEquals(130, original.sizeBytes());
    }

    @Test
    void shouldResumeConsumerAcrossCompactedOffsets() {
        ReplicatedPartition partition =
                new ReplicatedPartition(
                        0, 2, 50,
                        "B1",
                        List.of("B1", "B2", "B3"),
                        2
                );

        partition.appendForAcksAllAt(101, "A", 1000);
        partition.appendForAcksAllAt(102, "B", 1000);
        partition.appendForAcksAllAt(102, "C", 2000);
        partition.appendForAcksAllAt(101, "D", 2000);

        partition.replicateTo("B2", 4);
        partition.replicateTo("B3", 4);

        ConsumerGroupSimulator group =
                new ConsumerGroupSimulator(
                        "state-consumers",
                        "orders.state",
                        Map.of(0, new ReplicatedPartitionReader(partition))
                );

        long generation = group.join("C1");

        assertEquals(
                List.of(0L),
                offsets(group.poll("C1", generation, 0, 1))
                    );

        group.commit("C1", generation, 0, 1);

        // Устаревшие offsets 0 и 1 удаляются.
        assertEquals(
                2,
                partition.compactClosedSegments(3000, 1000)
                    );

        assertEquals(4, partition.highWatermark());
        assertEquals(4, partition.leaderLeo());
        assertEquals(0, partition.logStartOffset());

        group.failConsumer("C1");

        long newGeneration = group.join("C2");

        assertEquals(
                1,
                group.position("C2", newGeneration, 0)
                    );

        assertEquals(
                List.of(2L, 3L),
                offsets(group.poll("C2", newGeneration, 0, 10))
                    );

        assertEquals(
                4,
                group.position("C2", newGeneration, 0)
                    );

        assertEquals(1L, group.committedOffset(0));

        group.commit("C2", newGeneration, 0, 4);

        assertEquals(4L, group.committedOffset(0));
    }

    @Test
    void shouldKeepExpiredTombstoneInActiveSegment() {
        PartitionLog log = newLog();

        SimRecord tombstone =
                log.appendTombstoneAt(101, 1000);

        log.appendAt(102, "CREATED", 1500);

        assertTrue(tombstone.isTombstone());
        assertNull(tombstone.eventType());
        assertEquals(0, tombstone.offset());
        int deleted = log.compactClosedSegments(5000, 2000);
        assertEquals(0, deleted);
        LogSegment active = log.segments().getFirst();
        assertTrue(active.records().getFirst().isTombstone());
    }

    @Test
    void shouldSupportKeyRecreationAfterTombstone() {
        PartitionLog log = newLog();

        SimRecord tombstone = log.appendTombstoneAt(101, 1000);
        log.appendAt(102, "CREATED", 1100);
        log.appendAt(102, "RESERVED", 1500);


        log.appendAt(101, "CREATED", 2000);

        assertTrue(tombstone.isTombstone());
        assertNull(tombstone.eventType());
        assertEquals(0, tombstone.offset());
        int deleted = log.compactClosedSegments(5000, 2000);
        assertEquals(2, deleted);
        LogSegment compacted = log.segments().getFirst();
        assertTrue(compacted.records().isEmpty());
        List<SimRecord> records = log.readFrom(0, 10);

        assertEquals(
                List.of(2L, 3L),
                offsets(records)
                    );

        assertEquals(101L, records.getLast().orderId());
        assertEquals("CREATED", records.getLast().eventType());
        assertFalse(records.getLast().isTombstone());
    }

    @Test
    void shouldDetermineLatestValueByOffsetNotTimestamp() {
        PartitionLog log = newLog();

        log.appendAt(102, "PAID", 1100);
        log.appendAt(102, "CANCELLED", 1050);


        log.appendAt(101, "CREATED", 2000);

        int deleted = log.compactClosedSegments(5000, 2000);
        assertEquals(1, deleted);
        LogSegment compacted = log.segments().getFirst();
        assertEquals(1, compacted.records().size());
        assertEquals("CANCELLED", compacted.records().getFirst().eventType());
    }

    @Test
    void shouldCompactIdempotentlyWithoutResurrection() {
        PartitionLog log = newLog();

        log.appendAt(101, "A", 1000); // 0
        log.appendAt(102, "B", 1000); // 1

        log.appendAt(101, "C", 2000); // 2
        log.appendTombstoneAt(102, 2000); // 3

        log.appendAt(103, "D", 3000); // 4
        log.appendAt(101, "E", 3000); // 5

        int deleted = log.compactClosedSegments(6000, 1000);
        assertEquals(4, deleted);
        assertEquals(3, log.segments().size());
        List<SimRecord> recordsAfterFirstCompaction =
                log.readFrom(0, 10);

        assertEquals(
                List.of(4L, 5L),
                offsets(recordsAfterFirstCompaction)
                    );

        assertFalse(
                recordsAfterFirstCompaction.stream()
                                           .anyMatch(record -> record.orderId() == 102)
                   );

        assertEquals(6, log.nextOffset());
        assertEquals(0, log.logStartOffset());

        deleted = log.compactClosedSegments(6000, 1000);
        assertEquals(
                0,
                deleted
                    );
        assertEquals(0, deleted);
        assertEquals(3, log.segments().size());
        assertEquals(
                recordsAfterFirstCompaction,
                log.readFrom(0, 10)
                    );
    }

    @Test
    void shouldRejectCompactionOfUnreplicatedLog() {

        ReplicatedPartition partition =
                new ReplicatedPartition(
                        0, 2, 50,
                        "B1",
                        List.of("B1", "B2", "B3"),
                        2
                );

        partition.appendForAcksAllAt(101, "A", 1000);
        partition.appendForAcksAllAt(102, "B", 1000);
        partition.appendForAcksAllAt(102, "C", 2000);
        partition.appendForAcksAllAt(101, "D", 2000);
        partition.replicateTo("B2", 1);
        partition.replicateTo("B3", 0);

        long hwBefore = partition.highWatermark();
        long leoBefore = partition.leaderLeo();
        long startBefore = partition.logStartOffset();
        assertThrows(IllegalStateException.class, () -> partition.compactClosedSegments(5000, 1000));
        assertEquals(hwBefore, partition.highWatermark());
        assertEquals(leoBefore, partition.leaderLeo());
        assertEquals(startBefore, partition.logStartOffset());

        // Завершаем репликацию.
        partition.replicateTo("B2", 4);
        partition.replicateTo("B3", 4);

        assertEquals(4, partition.leaderLeo());
        assertEquals(4, partition.highWatermark());

// Проверяем физическую сохранность записей.
        assertEquals(
                List.of(0L, 1L, 2L, 3L),
                offsets(partition.readVisible(0, 10))
                    );
    }

    @Test
    void shouldResetConsumerPositionAfterRetention() {
        ReplicatedPartition partition =
                new ReplicatedPartition(
                        0, 2, 50,
                        "B1",
                        List.of("B1", "B2", "B3"),
                        2
                );
        ConsumerGroupSimulator group = new ConsumerGroupSimulator("1",
                                                                  "order.events",
                                                                  Map.of(0, new ReplicatedPartitionReader(partition)));
        partition.appendForAcksAllAt(101, "A", 1000);
        partition.appendForAcksAllAt(102, "B", 1000);
        partition.appendForAcksAllAt(102, "C", 2000);
        partition.appendForAcksAllAt(101, "D", 2000);

        partition.replicateTo("B2", 4);
        partition.replicateTo("B3", 4);
        long gen = group.join("C1");
        List<SimRecord> records = group.poll("C1", gen, 0, 1);

        assertEquals(1, records.size());
        assertEquals("A", records.getFirst().eventType());
        assertEquals(1, group.position("C1", gen, 0));
        group.commit("C1", gen, 0, 1);
        int deleted = partition.deleteExpiredSegments(5000, 1000);
        Long committedOffset = group.committedOffset(0);
        assertEquals(1, committedOffset);
        assertEquals(1, deleted);
        assertEquals(2, partition.logStartOffset());
        List<SimRecord> newRecords = group.poll("C1", gen, 0, 3);
        assertEquals(2, newRecords.size());
        assertEquals(4, group.position("C1", gen, 0));
        assertEquals(
                List.of(2L, 3L),
                offsets(newRecords)
                    );

        assertEquals(1L, group.committedOffset(0));

        group.failConsumer("C1");
        long gen2 = group.join("C2");
        assertEquals(2, group.position("C2", gen2, 0));
        assertEquals(
                2,
                group.position("C2", gen2, 0)
                    );
        assertEquals(
                List.of(2L, 3L),
                offsets(group.poll("C2", gen2, 0, 10))
                    );

        assertEquals(
                4,
                group.position("C2", gen2, 0)
                    );

        assertEquals(
                1L,
                group.committedOffset(0)
                    );
    }

    @Test
    void shouldThrowExceptionWhenInvalidArguments() {
        PartitionLog partitionLog = newLog();
        assertThrows(IllegalArgumentException.class, () -> partitionLog.compactClosedSegments(-1, 1000));
        assertThrows(IllegalArgumentException.class, () -> partitionLog.compactClosedSegments(1000, -2));
    }

    @Test
    void shouldThrowExceptionWhenAppendNullEventType() {
        PartitionLog partitionLog = newLog();
        assertThrows(IllegalArgumentException.class, () -> partitionLog.append(101, null));
    }

    @Test
    void shouldPreserveMaterializedStateAfterCompaction() {
        PartitionLog log = newLog();

        log.appendAt(101, "CREATED", 1000);
        log.appendAt(102, "CREATED", 1000);

        log.appendAt(101, "PAID", 2000);
        log.appendAt(103, "CREATED", 2000);

        log.appendTombstoneAt(102, 3000);
        log.appendAt(101, "COMPLETED", 3000);

        log.appendAt(103, "RESERVED", 4000);

        Map<Long, String> before =
                OrderStateRebuilder.rebuildState(log.readFrom(0, 100));

        assertEquals(
                Map.of(
                        101L, "COMPLETED",
                        103L, "RESERVED"
                      ),
                before
                    );

        assertEquals(
                5,
                log.compactClosedSegments(10000, 1000)
                    );

        Map<Long, String> after =
                OrderStateRebuilder.rebuildState(log.readFrom(0, 100));

        assertEquals(before, after);

        assertEquals(
                List.of(5L, 6L),
                offsets(log.readFrom(0, 100))
                    );
    }

    @Test
    void shouldRebuildStateWithStandaloneTombstone() {
        PartitionLog log = newLog();

        log.appendAt(101, "CREATED", 500);  // 0
        log.appendTombstoneAt(101, 1000);  // 1
        log.appendAt(102, "PAID", 1500);    // 2

        assertEquals(
                1,
                log.compactClosedSegments(2500, 2000)
                    );

        List<SimRecord> records = log.readFrom(0, 10);

        assertEquals(
                List.of(1L, 2L),
                offsets(records)
                    );

        Map<Long, String> state =
                OrderStateRebuilder.rebuildState(records);

        assertEquals(
                Map.of(102L, "PAID"),
                state
                    );

        assertFalse(state.containsKey(101L));
    }

    private PartitionLog newLog() {
        return new PartitionLog(0, 2, 50);
    }

    private List<Long> offsets(List<SimRecord> records) {
        return records.stream()
                      .map(SimRecord::offset)
                      .toList();
    }
}
