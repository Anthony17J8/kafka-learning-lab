package dev.kafka.simulator;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TransactionalConsumerGroupTest {

    @Test
    void shouldStopReadCommittedConsumerAtLso() {
        TransactionalPartition partition = newPartition();

        partition.appendNonTransactional(
                101, "OrderCreated"
                                        ); // 0

        partition.beginTransaction("T1");

        partition.appendTransactional(
                "T1", 101, "PaymentCompleted"
                                     ); // 1

        partition.appendNonTransactional(
                102, "OrderCreated"
                                        ); // 2

        replicateAll(partition);

        assertEquals(3, partition.highWatermark());
        assertEquals(1, partition.lastStableOffset());

        ConsumerGroupSimulator group = newGroup(
                partition,
                IsolationLevel.READ_COMMITTED
                                               );

        long gen = group.join("C1");

        assertEquals(
                List.of(0L),
                offsets(group.poll("C1", gen, 0, 10))
                    );

        assertEquals(1, group.position("C1", gen, 0));

        assertTrue(
                group.poll("C1", gen, 0, 10).isEmpty()
                  );

        assertEquals(1, group.position("C1", gen, 0));
        assertNull(group.committedOffset(0));
    }

    @Test
    void shouldReadOpenTransactionInReadUncommitted() {
        TransactionalPartition partition = newPartition();

        partition.appendNonTransactional(
                101, "OrderCreated"
                                        ); // 0

        partition.beginTransaction("T1");

        partition.appendTransactional(
                "T1", 101, "PaymentCompleted"
                                     ); // 1

        partition.appendNonTransactional(
                102, "OrderCreated"
                                        ); // 2

        replicateAll(partition);

        ConsumerGroupSimulator group = newGroup(
                partition,
                IsolationLevel.READ_UNCOMMITTED
                                               );

        long gen = group.join("C1");

        assertEquals(
                List.of(0L, 1L, 2L),
                offsets(group.poll("C1", gen, 0, 10))
                    );

        assertEquals(3, group.position("C1", gen, 0));
        assertNull(group.committedOffset(0));
    }


    @Test
    void shouldResumeAfterCommitMarkerReplication() {
        TransactionalPartition partition = newPartition();

        partition.beginTransaction("T1");

        partition.appendTransactional(
                "T1", 101, "PaymentCompleted"
                                     ); // 0

        partition.appendNonTransactional(
                102, "OrderCreated"
                                        ); // 1

        replicateAll(partition);

        ConsumerGroupSimulator group = newGroup(
                partition,
                IsolationLevel.READ_COMMITTED
                                               );

        long gen = group.join("C1");

        assertTrue(
                group.poll("C1", gen, 0, 10).isEmpty()
                  );

        assertEquals(0, group.position("C1", gen, 0));

        partition.commitTransaction("T1"); // marker 2

        // Marker существует только у Leader.
        assertEquals(3, partition.leaderLeo());
        assertEquals(2, partition.highWatermark());
        assertEquals(0, partition.lastStableOffset());

        assertTrue(
                group.poll("C1", gen, 0, 10).isEmpty()
                  );

        assertEquals(0, group.position("C1", gen, 0));

        replicateAll(partition);

        assertEquals(3, partition.lastStableOffset());

        assertEquals(
                List.of(0L, 1L),
                offsets(group.poll("C1", gen, 0, 10))
                    );

        // Position проходит также COMMIT Marker.
        assertEquals(3, group.position("C1", gen, 0));
        assertNull(group.committedOffset(0));
    }

    @Test
    void shouldAdvancePositionAcrossAbortedTransaction() {
        TransactionalPartition partition = newPartition();

        partition.beginTransaction("T1");

        partition.appendTransactional(
                "T1", 101, "PaymentStarted"
                                     ); // 0

        partition.appendTransactional(
                "T1", 101, "PaymentCompleted"
                                     ); // 1

        partition.abortTransaction("T1"); // marker 2

        replicateAll(partition);

        assertEquals(3, partition.lastStableOffset());

        ConsumerGroupSimulator group = newGroup(
                partition,
                IsolationLevel.READ_COMMITTED
                                               );

        long gen = group.join("C1");

        assertEquals(0, group.position("C1", gen, 0));

        List<SimRecord> records =
                group.poll("C1", gen, 0, 10);

        assertTrue(records.isEmpty());

        assertEquals(
                3,
                group.position("C1", gen, 0)
                    );

        assertNull(group.committedOffset(0));

        // Скрытый стабильный диапазон пройден.
        group.commit("C1", gen, 0, 3);

        assertEquals(3L, group.committedOffset(0));
    }


    @Test
    void shouldNotAdvanceBeyondUnstableTransaction() {
        TransactionalPartition partition = newPartition();

        partition.beginTransaction("T1");

        partition.appendTransactional(
                "T1", 101, "A"
                                     ); // 0

        partition.abortTransaction("T1"); // 1

        replicateAll(partition);

        partition.beginTransaction("T2");

        partition.appendTransactional(
                "T2", 102, "B"
                                     ); // 2

        partition.appendNonTransactional(
                103, "C"
                                        ); // 3

        replicateAll(partition);

        assertEquals(4, partition.highWatermark());
        assertEquals(2, partition.lastStableOffset());

        ConsumerGroupSimulator group = newGroup(
                partition,
                IsolationLevel.READ_COMMITTED
                                               );

        long gen = group.join("C1");

        assertTrue(
                group.poll("C1", gen, 0, 10).isEmpty()
                  );

        assertEquals(2, group.position("C1", gen, 0));

        assertTrue(
                group.poll("C1", gen, 0, 10).isEmpty()
                  );

        assertEquals(2, group.position("C1", gen, 0));

        partition.commitTransaction("T2"); // marker 4
        replicateAll(partition);

        assertEquals(
                List.of(2L, 3L),
                offsets(group.poll("C1", gen, 0, 10))
                    );

        assertEquals(5, group.position("C1", gen, 0));
    }


    @Test
    void shouldRespectMaxRecordsWithoutSkippingVisibleData() {
        TransactionalPartition partition = newPartition();

        partition.appendNonTransactional(
                101, "A"
                                        ); // 0

        partition.beginTransaction("T1");

        partition.appendTransactional(
                "T1", 102, "B"
                                     ); // 1

        partition.abortTransaction("T1"); // 2

        partition.appendNonTransactional(
                103, "C"
                                        ); // 3

        partition.appendNonTransactional(
                104, "D"
                                        ); // 4

        replicateAll(partition);

        ConsumerGroupSimulator group = newGroup(
                partition,
                IsolationLevel.READ_COMMITTED
                                               );

        long gen = group.join("C1");

        assertEquals(
                List.of(0L, 3L),
                offsets(group.poll("C1", gen, 0, 2))
                    );

        assertEquals(4, group.position("C1", gen, 0));

        assertEquals(
                List.of(4L),
                offsets(group.poll("C1", gen, 0, 2))
                    );

        assertEquals(5, group.position("C1", gen, 0));
        assertNull(group.committedOffset(0));
    }

    @Test
    void shouldSkipControlMarkersInReadUncommitted() {
        TransactionalPartition partition = newPartition();
        partition.beginTransaction("T1");
        partition.appendTransactional("T1", 101, "A");
        partition.abortTransaction("T1");
        partition.beginTransaction("T2");
        partition.appendTransactional("T2", 101, "B");
        partition.commitTransaction("T2");
        replicateAll(partition);

        ConsumerGroupSimulator consumerGroup = newGroup(partition, IsolationLevel.READ_UNCOMMITTED);
        long gen = consumerGroup.join("C1");
        List<SimRecord> records = consumerGroup.poll("C1", gen, 0, 4);
        assertEquals(2, records.size());
        assertEquals(4, consumerGroup.position("C1", gen, 0));
        Long committedOffset = consumerGroup.committedOffset(0);
        assertNull(committedOffset);
        assertEquals(
                List.of(0L, 2L),
                offsets(records)
                    );
    }

    @Test
    void shouldResumeFromCommittedOffsetAfterConsumerFailure() {
        TransactionalPartition partition = newPartition();
        partition.appendNonTransactional(101, "A");
        partition.beginTransaction("T1");
        partition.appendTransactional("T1", 101, "B");
        partition.abortTransaction("T1");
        partition.appendNonTransactional(101, "C");
        partition.appendNonTransactional(101, "D");
        replicateAll(partition);

        ConsumerGroupSimulator consumerGroup = newGroup(partition, IsolationLevel.READ_COMMITTED);
        long gen = consumerGroup.join("C1");
        List<SimRecord> records = consumerGroup.poll("C1", gen, 0, 4);
        consumerGroup.commit("C1", gen, 0, 1);
        assertEquals(3, records.size());
        assertEquals(List.of(0L, 3L, 4L), offsets(records));
        consumerGroup.failConsumer("C1");
        gen = consumerGroup.join("C2");
        assertEquals(
                1,
                consumerGroup.position("C2", gen, 0)
                    );
        List<SimRecord> newRecords = consumerGroup.poll("C2", gen, 0, 4);
        assertEquals(2, newRecords.size());
        assertEquals(List.of(3L, 4L), offsets(newRecords));
        assertEquals(5, consumerGroup.position("C2", gen, 0));
        assertEquals(
                1L,
                consumerGroup.committedOffset(0)
                    );
    }

    @Test
    void shouldRejectCommitBeyondLsoBoundedPosition() {
        TransactionalPartition partition = newPartition();
        partition.appendNonTransactional(101, "A");
        partition.appendNonTransactional(101, "A-2");
        partition.beginTransaction("T1");
        partition.appendTransactional("T1", 101, "B");
        partition.appendNonTransactional(101, "C");
        partition.appendNonTransactional(101, "D");
        replicateAll(partition);

        ConsumerGroupSimulator consumerGroup = newGroup(partition, IsolationLevel.READ_COMMITTED);
        long gen = consumerGroup.join("C1");
        List<SimRecord> records = consumerGroup.poll("C1", gen, 0, 5);
        assertEquals(
                List.of(0L, 1L),
                offsets(records)
                    );
        long positionBefore = consumerGroup.position("C1", gen, 0);
        Long committedOffsetBefore = consumerGroup.committedOffset(0);
        assertEquals(5, partition.highWatermark());
        assertEquals(2, partition.lastStableOffset());

        assertEquals(2, positionBefore);
        assertNull(committedOffsetBefore);
        assertThrows(IllegalArgumentException.class, () -> consumerGroup.commit("C1", gen, 0, 5));
        assertEquals(positionBefore, consumerGroup.position("C1", gen, 0));
        assertEquals(committedOffsetBefore, consumerGroup.committedOffset(0));
    }

    @Test
    void shouldFenceStaleConsumerAfterTransactionalRebalance() {
        TransactionalPartition partition = newPartition();
        partition.appendNonTransactional(101, "A");
        partition.beginTransaction("T1");
        partition.appendTransactional("T1", 101, "B");
        partition.commitTransaction("T1");
        partition.appendNonTransactional(101, "C");
        replicateAll(partition);

        ConsumerGroupSimulator consumerGroup = newGroup(partition, IsolationLevel.READ_COMMITTED);
        long gen1 = consumerGroup.join("C1");
        consumerGroup.poll("C1", gen1, 0, 2);
        consumerGroup.join("C2");
        assertThrows(IllegalStateException.class, () -> consumerGroup.commit("C1", gen1, 0, 3));
        assertThrows(IllegalStateException.class, () -> consumerGroup.poll("C1", gen1, 0, 1));
    }

    @Test
    void shouldMaintainIndependentIsolationLevels() {
        TransactionalPartition partition = newPartition();
        partition.appendNonTransactional(101, "A");
        partition.beginTransaction("T1");
        partition.appendTransactional("T1", 101, "B");
        partition.commitTransaction("T1");

        partition.beginTransaction("T2");
        partition.appendTransactional("T2", 102, "Z");
        partition.appendNonTransactional(101, "C");
        replicateAll(partition);

        ConsumerGroupSimulator consGroup1 = newGroup(partition, "analytics", IsolationLevel.READ_UNCOMMITTED);
        ConsumerGroupSimulator consGroup2 = newGroup(partition, "payments", IsolationLevel.READ_COMMITTED);

        long gen1 = consGroup1.join("CA1");
        long gen2 = consGroup2.join("CP1");

        List<SimRecord> analyticsRec = consGroup1.poll("CA1", gen1, 0, 10);
        assertEquals(4, analyticsRec.size());

        List<SimRecord> paymentRec = consGroup2.poll("CP1", gen2, 0, 10);
        assertEquals(2, paymentRec.size());

        assertEquals(
                List.of(0L, 1L, 3L, 4L),
                offsets(analyticsRec)
                    );

        assertEquals(
                List.of(0L, 1L),
                offsets(paymentRec)
                    );

        assertEquals(
                5,
                consGroup1.position("CA1", gen1, 0)
                    );

        assertEquals(
                3,
                consGroup2.position("CP1", gen2, 0)
                    );
        consGroup1.commit("CA1", gen1, 0, 5);
        consGroup2.commit("CP1", gen2, 0, 3);

        assertEquals(5L, consGroup1.committedOffset(0));
        assertEquals(3L, consGroup2.committedOffset(0));

        partition.abortTransaction("T2"); // offset 5

        replicateAll(partition);
        assertTrue(
                consGroup1.poll("CA1", gen1, 0, 10)
                          .isEmpty()
                  );

        assertEquals(
                List.of(4L),
                offsets(consGroup2.poll("CP1", gen2, 0, 10))
                    );

        assertEquals(
                6,
                consGroup1.position("CA1", gen1, 0)
                    );

        assertEquals(
                6,
                consGroup2.position("CP1", gen2, 0)
                    );

        assertEquals(5L, consGroup1.committedOffset(0));
        assertEquals(3L, consGroup2.committedOffset(0));
    }

    @Test
    void shouldConsumeNonTransactionalPartitionWithReadCommitted() {
        ReplicatedPartition partition =
                new ReplicatedPartition(
                        0, 2, 50,
                        "B1",
                        List.of("B1", "B2", "B3"),
                        2
                );
        partition.appendForAcksAll(101, "A");
        partition.appendForAcksAll(101, "B");
        partition.appendForAcksAll(101, "C");
        replicateAll(partition);

        ConsumerGroupSimulator consumerGroup = new ConsumerGroupSimulator("test", "order.events", Map.of(0, partition),
                                                                          IsolationLevel.READ_COMMITTED);

        long gen = consumerGroup.join("C1");
        List<SimRecord> records = consumerGroup.poll("C1", gen, 0, 3);
        assertEquals(3, records.size());
        assertEquals(List.of(0L, 1L, 2L), offsets(records));
        assertEquals(3, consumerGroup.position("C1", gen, 0));
        assertNull(consumerGroup.committedOffset(0));
    }

    @Test
    void shouldRejectNullIsolationLevel() {
        TransactionalPartition partition = newPartition();

        assertThrows(
                IllegalArgumentException.class,
                () -> new ConsumerGroupSimulator(
                        "payments",
                        "orders.events",
                        Map.of(0, partition),
                        null
                )
                    );
    }

    @Test
    void shouldCalculateLagAccordingToIsolationLevel() {
        TransactionalPartition partition = newPartition();
        partition.appendNonTransactional(101, "A");
        partition.appendNonTransactional(101, "B");
        partition.beginTransaction("T1");
        partition.appendTransactional("T1", 101, "C");
        partition.appendNonTransactional(101, "D");
        partition.appendNonTransactional(101, "E");
        replicateAll(partition);

        ConsumerGroupSimulator gA = newGroup(partition, "GA", IsolationLevel.READ_UNCOMMITTED);
        ConsumerGroupSimulator gB = newGroup(partition, "GB", IsolationLevel.READ_COMMITTED);

        long genA = gA.join("C1A");
        long genB = gB.join("C1B");
        gA.poll("C1A", genA, 0, 1);
        gB.poll("C1B", genB, 0, 1);

        assertEquals(5, gA.visibilityEndOffset(0));
        assertEquals(2, gB.visibilityEndOffset(0));

        assertEquals(1, gA.position("C1A", genA, 0));
        assertEquals(1, gB.position("C1B", genB, 0));

        assertEquals(4, gA.fetchLag(0));
        assertEquals(1, gB.fetchLag(0));

        assertEquals(5, gA.committedLag(0));
        assertEquals(2, gB.committedLag(0));

        gA.commit("C1A", genA, 0, 1);
        gB.commit("C1B", genB, 0, 1);

        assertEquals(4, gA.fetchLag(0));
        assertEquals(1, gB.fetchLag(0));

        assertEquals(4, gA.committedLag(0));
        assertEquals(1, gB.committedLag(0));
    }

    @Test
    void shouldAccountForRetentionWhenCalculatingCommittedLag() {
        ReplicatedPartition partition =
                new ReplicatedPartition(
                        0, 2, 50,
                        "B1",
                        List.of("B1", "B2", "B3"),
                        2
                );
        partition.appendForAcksAllAt(101, "A", 1000);
        partition.appendForAcksAllAt(101, "B", 1000);
        partition.appendForAcksAllAt(101, "C", 1000);
        partition.appendForAcksAllAt(101, "D", 1000);
        partition.appendForAcksAllAt(101, "E", 1000);
        replicateAll(partition);
        ConsumerGroupSimulator consumerGroup = new ConsumerGroupSimulator("test", "test", Map.of(0, partition),
                                                                          IsolationLevel.READ_COMMITTED);

        long gen = consumerGroup.join("C1");
        consumerGroup.poll("C1", gen, 0, 1);
        consumerGroup.commit("C1", gen, 0, 1);
        partition.deleteExpiredSegments(5000, 1000);
        assertEquals(1, consumerGroup.committedLag(0));
        assertEquals(1, consumerGroup.committedOffset(0));
        assertEquals(4, partition.logStartOffset());
        assertEquals(1, consumerGroup.position("C1", gen, 0));

        List<SimRecord> records =
                consumerGroup.poll("C1", gen, 0, 1);

        assertEquals(List.of(4L), offsets(records));

        assertEquals(5, consumerGroup.position("C1", gen, 0));
        assertEquals(0, consumerGroup.fetchLag(0));
        assertEquals(1, consumerGroup.committedLag(0));
        assertEquals(1L, consumerGroup.committedOffset(0));

        consumerGroup.commit("C1", gen, 0, 5);

        assertEquals(0, consumerGroup.fetchLag(0));
        assertEquals(0, consumerGroup.committedLag(0));
        assertEquals(5L, consumerGroup.committedOffset(0));
    }

    private TransactionalPartition newPartition() {
        return new TransactionalPartition(
                0,
                3,
                50,
                "B1",
                List.of("B1", "B2", "B3"),
                2
        );
    }

    private void replicateAll(TransactionalPartition partition) {
        long leo = partition.leaderLeo();

        partition.replicateTo("B2", leo);
        partition.replicateTo("B3", leo);
    }

    private void replicateAll(ReplicatedPartition partition) {
        long leo = partition.leaderLeo();

        partition.replicateTo("B2", leo);
        partition.replicateTo("B3", leo);
    }

    private ConsumerGroupSimulator newGroup(
            TransactionalPartition partition,
            IsolationLevel isolationLevel
                                           ) {
        return newGroup(partition, "orders.events", isolationLevel);
    }

    private ConsumerGroupSimulator newGroup(
            TransactionalPartition partition,
            String groupId,
            IsolationLevel isolationLevel
                                           ) {
        return new ConsumerGroupSimulator(
                groupId,
                "orders.events",
                Map.of(0, partition),
                isolationLevel);
    }

    private List<Long> offsets(
            List<SimRecord> records
                              ) {
        return records.stream()
                      .map(SimRecord::offset)
                      .toList();
    }
}
