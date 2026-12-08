package dev.kafka.simulator;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PartitionReaderTest {

    @Test
    void shouldSharePartitionStateBetweenReadersWithDifferentIsolationLevels() {
        TransactionalPartition partition = newTxPartition(0);

        ConsumerReadablePartition committedReader =
                new TransactionalPartitionReader(
                        partition,
                        IsolationLevel.READ_COMMITTED
                );

        ConsumerReadablePartition uncommittedReader =
                new TransactionalPartitionReader(
                        partition,
                        IsolationLevel.READ_UNCOMMITTED
                );

        partition.beginTransaction("T1");

        partition.appendTransactional(
                "T1", 101, "A"
                                     ); // 0

        partition.appendNonTransactional(
                102, "B"
                                        ); // 1

        replicateAll(partition);

        assertEquals(0, committedReader.visibleEndOffset());
        assertEquals(2, uncommittedReader.visibleEndOffset());

        assertTrue(committedReader.read(0, 10).isEmpty());

        assertEquals(
                List.of(0L, 1L),
                offsets(uncommittedReader.read(0, 10))
                    );

        partition.commitTransaction("T1"); // marker 2

        assertEquals(0, committedReader.visibleEndOffset());

        replicateAll(partition);

        assertEquals(3, committedReader.visibleEndOffset());
        assertEquals(3, uncommittedReader.visibleEndOffset());

        assertEquals(
                List.of(0L, 1L),
                offsets(committedReader.read(0, 10))
                    );

        assertEquals(
                committedReader.read(0, 10),
                uncommittedReader.read(0, 10)
                    );
    }

    @Test
    void shouldExposeLiveReplicationAndRetentionBoundaries() {
        ReplicatedPartition partition = newPartition(0);

        ReplicatedPartitionReader reader = new ReplicatedPartitionReader(partition);
        partition.appendForAcksAllAt(101, "A", 1000);
        partition.appendForAcksAllAt(101, "B", 1000);
        partition.appendForAcksAllAt(101, "C", 1000);

        // before replication
        assertEquals(0, reader.visibleEndOffset());
        assertEquals(0, reader.logStartOffset());
        assertEquals(0, reader.read(0, 10).size());

        replicateAll(partition);

        // after replication
        assertEquals(3, reader.visibleEndOffset());
        assertEquals(0, reader.logStartOffset());
        assertEquals(3, reader.read(0, 10).size());
        assertEquals(List.of(0L, 1L, 2L), offsets(reader.read(0, 10)));

        // after retention
        int deleted = partition.deleteExpiredSegments(5000, 1000);
        assertEquals(1, deleted);
        assertEquals(3, reader.visibleEndOffset());
        assertEquals(2, reader.logStartOffset());
        assertEquals(1, reader.read(2, 10).size());
        assertEquals(List.of(2L), offsets(reader.read(2, 10)));
        assertThrows(
                OffsetOutOfRangeException.class,
                () -> reader.read(0, 10));
    }

    @Test
    void shouldRejectNullPartitionInReaders() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new ReplicatedPartitionReader(null)
                    );

        assertThrows(
                IllegalArgumentException.class,
                () -> new TransactionalPartitionReader(
                        null,
                        IsolationLevel.READ_COMMITTED
                )
                    );
    }

    @Test
    void shouldValidateAndDefensivelyCopyReaderAssignments() {
        ReplicatedPartition partition = newPartition(0);

        ReplicatedPartitionReader reader =
                new ReplicatedPartitionReader(partition);

        assertThrows(IllegalArgumentException.class, () -> newGroup("A", null));
        assertThrows(IllegalArgumentException.class, () -> newGroup("A", Map.of()));
        assertThrows(IllegalArgumentException.class, () -> newGroup("A", Map.of(-1, reader)));
        Map<Integer, ConsumerReadablePartition> keyNull = new HashMap<>();
        keyNull.put(null, reader);
        assertThrows(IllegalArgumentException.class, () -> newGroup("A", keyNull));

        Map<Integer, ConsumerReadablePartition> valueNull = new HashMap<>();
        valueNull.put(0, null);
        assertThrows(IllegalArgumentException.class, () -> newGroup("A", valueNull));

        Map<Integer, ConsumerReadablePartition> readers = new HashMap<>();

        readers.put(0, reader);

        ConsumerGroupSimulator group =
                new ConsumerGroupSimulator(
                        "test-group",
                        "orders.events",
                        readers
                );

        readers.clear();

        long gen = group.join("C1");

        assertEquals(
                Set.of(0),
                group.partitionsFor("C1")
                    );

        // Изменяем исходный журнал после создания группы.
        partition.appendForAcksAll(101, "A");

        replicateAll(partition);

        assertEquals(
                List.of(0L),
                offsets(group.poll("C1", gen, 0, 10))
                    );

        assertEquals(
                1,
                group.position("C1", gen, 0)
                    );
    }

    @Test
    void shouldReadVisibleRecordsAfterMultipleBatchesOfAbortedData() {

        TransactionalPartition partition = newTxPartition(0);
        partition.beginTransaction("T1");
        IntStream.range(0, 70)
                 .forEach(num -> partition.appendTransactional("T1", 101, "Event-" + num));
        partition.abortTransaction("T1");
        partition.appendNonTransactional(101, "A");
        partition.appendNonTransactional(101, "B");
        replicateAll(partition);

        ConsumerGroupSimulator group = newGroup("G1", Map.of(0, new TransactionalPartitionReader(partition,
                                                                                                 IsolationLevel.READ_COMMITTED)));

        long gen = group.join("C1");

        assertEquals(73, partition.leaderLeo());
        assertEquals(73, partition.highWatermark());
        assertEquals(73, partition.lastStableOffset());

        List<SimRecord> records = group.poll("C1", gen, 0, 1);
        assertEquals(1, records.size());
        assertEquals(List.of(71L), offsets(records));
        assertEquals(72, group.position("C1", gen, 0));
        assertNull(group.committedOffset(0));

        List<SimRecord> otherRecords = group.poll("C1", gen, 0, 10);
        assertEquals(1, otherRecords.size());
        assertEquals(List.of(72L), offsets(otherRecords));
        assertEquals(73, group.position("C1", gen, 0));
        assertNull(group.committedOffset(0));

        assertTrue(
                group.poll("C1", gen, 0, 10).isEmpty()
                  );

        assertEquals(
                73,
                group.position("C1", gen, 0)
                    );

        assertNull(group.committedOffset(0));
    }

    @Test
    void shouldStopBatchReadingAtLsoAfterHiddenRecords() {
        TransactionalPartition partition = newTxPartition(0);
        partition.beginTransaction("T1");
        IntStream.range(0, 70)
                 .forEach(num -> partition.appendTransactional("T1", 101, "Event-" + num));
        partition.abortTransaction("T1");

        partition.beginTransaction("T2");
        partition.appendTransactional("T2", 101, "B");

        partition.appendNonTransactional(101, "A");

        replicateAll(partition);

        assertEquals(73, partition.highWatermark());
        assertEquals(71, partition.lastStableOffset());

        ConsumerGroupSimulator group = newGroup("G1", Map.of(0, new TransactionalPartitionReader(partition,
                                                                                                 IsolationLevel.READ_COMMITTED)));



        long gen = group.join("C1");

        assertTrue(
                group.poll("C1", gen, 0, 10).isEmpty()
                  );

        assertEquals(71, group.position("C1", gen, 0));
        assertNull(group.committedOffset(0));

        assertTrue(
                group.poll("C1", gen, 0, 10).isEmpty()
                  );

        assertEquals(71, group.position("C1", gen, 0));

        partition.commitTransaction("T2");

        assertEquals(74, partition.leaderLeo());
        assertEquals(73, partition.highWatermark());
        assertEquals(71, partition.lastStableOffset());

        assertTrue(
                group.poll("C1", gen, 0, 10).isEmpty()
                  );

        assertEquals(71, group.position("C1", gen, 0));
        assertNull(group.committedOffset(0));

        replicateAll(partition);

        List<SimRecord> records = group.poll("C1", gen, 0, 10);
        assertEquals(2, records.size());
        assertNull(group.committedOffset(0));
        assertEquals(List.of(71L, 72L), offsets(records));
        assertEquals(74, partition.highWatermark());
        assertEquals(74, partition.lastStableOffset());
        assertEquals(74, partition.leaderLeo());
        assertEquals(74, group.position("C1", gen, 0));
    }

    private List<Long> offsets(List<SimRecord> records) {
        return records.stream()
                      .map(SimRecord::offset)
                      .toList();
    }

    private ReplicatedPartition newPartition(int partitionId) {
        return new ReplicatedPartition(
                partitionId,
                2,
                50,
                "B1",
                List.of("B1", "B2", "B3"),
                2
        );
    }

    private TransactionalPartition newTxPartition(int partitionId) {
        return new TransactionalPartition(
                partitionId,
                2,
                50,
                "B1",
                List.of("B1", "B2", "B3"),
                2
        );
    }

    private void replicateAll(ReplicatedPartition partition) {
        long leo = partition.leaderLeo();

        partition.replicateTo("B2", leo);
        partition.replicateTo("B3", leo);
    }

    private void replicateAll(TransactionalPartition partition) {
        long leo = partition.leaderLeo();

        partition.replicateTo("B2", leo);
        partition.replicateTo("B3", leo);
    }

    private ConsumerGroupSimulator newGroup(String groupId,
                                            Map<Integer, ConsumerReadablePartition> partitionMap
                                           ) {
        return new ConsumerGroupSimulator(
                groupId,
                "orders.events",
                partitionMap);
    }
}
