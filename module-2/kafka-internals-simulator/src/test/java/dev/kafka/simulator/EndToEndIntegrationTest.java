package dev.kafka.simulator;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class EndToEndIntegrationTest {

    private static final String TOPIC = "orders.events";


    @Test
    void shouldDuplicateBusinessEffectAfterFailureBeforeCommit() {
        ReplicatedPartition partition = newPartition(0);

        partition.appendForAcksAll(101, "PaymentCompleted");

        replicateAll(partition);

        assertReplicationInvariants(partition);

        ProcessingStore store = new ProcessingStore();

        ConsumerGroupSimulator group = newGroup(
                Map.of(0, new ReplicatedPartitionReader(partition))
                                               );

        long gen1 = group.join("C1");

        List<SimRecord> firstDelivery =
                group.poll("C1", gen1, 0, 10);

        assertEquals(
                List.of(0L),
                offsets(firstDelivery)
                    );

        firstDelivery.forEach(store::process);

        assertEquals(1, store.effectCount(101));
        assertEquals(1, group.position("C1", gen1, 0));
        assertNull(group.committedOffset(0));

        assertConsumerInvariants(group, "C1", gen1, 0);
        group.failConsumer("C1");


        long gen2 = group.join("C2");

        assertEquals(
                0,
                group.position("C2", gen2, 0)
                    );

        List<SimRecord> secondDelivery =
                group.poll("C2", gen2, 0, 10);

        assertEquals(firstDelivery, secondDelivery);

        secondDelivery.forEach(store::process);

        group.commit("C2", gen2, 0, 1);

        assertEquals(2, store.effectCount(101));
        assertEquals(1L, group.committedOffset(0));

        assertTrue(
                group.poll("C2", gen2, 0, 10).isEmpty()
                  );

        assertConsumerInvariants(group, "C2", gen2, 0);
    }

    @Test
    void shouldPreventDuplicateBusinessEffectUsingIdempotency() {
        ReplicatedPartition partition = newPartition(0);

        partition.appendForAcksAll(101, "PaymentCompleted");

        replicateAll(partition);
        assertReplicationInvariants(partition);

        ProcessingStore store = new ProcessingStore();

        ConsumerGroupSimulator group = newGroup(
                Map.of(0, new ReplicatedPartitionReader(partition))
                                               );

        long gen1 = group.join("C1");

        List<SimRecord> firstDelivery =
                group.poll("C1", gen1, 0, 10);

        assertEquals(
                List.of(0L),
                offsets(firstDelivery)
                    );

        assertEquals(1, firstDelivery.size());
        SimRecord record = firstDelivery.getFirst();
        boolean processed = store.processOnce(TOPIC, record);
        assertTrue(processed);

        assertEquals(1, store.effectCount(101));
        assertEquals(1, store.processedRecordCount());
        assertEquals(1, group.position("C1", gen1, 0));
        assertNull(group.committedOffset(0));

        assertConsumerInvariants(group, "C1", gen1, 0);

        group.failConsumer("C1");

        long gen2 = group.join("C2");

        assertEquals(
                0,
                group.position("C2", gen2, 0)
                    );

        List<SimRecord> secondDelivery =
                group.poll("C2", gen2, 0, 10);

        assertEquals(firstDelivery, secondDelivery);

        assertEquals(1, secondDelivery.size());
        SimRecord theSameRecord = secondDelivery.getFirst();
        boolean processedTheSame = store.processOnce(TOPIC, theSameRecord);
        assertFalse(processedTheSame);
        assertEquals(1, store.processedRecordCount());

        group.commit("C2", gen2, 0, 1);

        assertEquals(1, store.effectCount(101));
        assertEquals(1L, group.committedOffset(0));

        assertTrue(
                group.poll("C2", gen2, 0, 10).isEmpty()
                  );

        assertConsumerInvariants(group, "C2", gen2, 0);
    }

    @Test
    void shouldLoseBusinessEffectWhenCommitPrecedesProcessing() {
        ReplicatedPartition partition = newPartition(0);

        partition.appendForAcksAll(101, "PaymentCompleted");

        replicateAll(partition);

        assertReplicationInvariants(partition);

        ProcessingStore store = new ProcessingStore();

        ConsumerGroupSimulator group = newGroup(
                Map.of(0, new ReplicatedPartitionReader(partition))
                                               );

        long gen1 = group.join("C1");

        List<SimRecord> firstDelivery =
                group.poll("C1", gen1, 0, 10);

        assertEquals(
                List.of(0L),
                offsets(firstDelivery)
                    );

        assertEquals(1, firstDelivery.size());

        group.commit("C1", gen1, 0, 1);

        assertConsumerInvariants(group, "C1", gen1, 0);
        group.failConsumer("C1");

        long gen2 = group.join("C2");

        assertEquals(
                1,
                group.position("C2", gen2, 0)
                    );

        List<SimRecord> secondDelivery =
                group.poll("C2", gen2, 0, 10);

        assertTrue(secondDelivery.isEmpty());

        assertEquals(0, store.effectCount(101));
        assertEquals(1L, group.committedOffset(0));
        assertEquals(1, partition.highWatermark());
        assertEquals(1, partition.leaderLeo());
        assertEquals(
                List.of(0L),
                offsets(partition.readVisible(0, 10))
                    );

        assertConsumerInvariants(group, "C2", gen2, 0);
    }

    @Test
    void shouldDeduplicateByTopicPartitionAndOffset() {
        ReplicatedPartition partition0 = newPartition(0);
        ReplicatedPartition partition1 = new ReplicatedPartition(1,
                                                                 2,
                                                                 50,
                                                                 "B2",
                                                                 List.of("B1", "B2", "B3"), 2);
        ReplicatedPartition partition01 = new ReplicatedPartition(0, 2, 50,
                                                                  "B1",
                                                                  List.of("B1", "B2", "B3"), 2);
        ProcessingStore store = new ProcessingStore();
        SimRecord record1 = partition0.appendForAcksAll(101, "OrderCreated");
        SimRecord record2 = partition0.appendForAcksAll(101, "PaymentCompleted");
        SimRecord record3 = partition1.appendForAcksAll(102, "OrderCreated");
        SimRecord record4 = partition01.appendForAcksAll(101, "AuditCreated");
        assertTrue(store.processOnce("orders.events", record1));
        assertTrue(store.processOnce("orders.events", record2));
        assertTrue(store.processOnce("orders.events", record3));
        assertTrue(store.processOnce("orders.audit", record4));

        assertFalse(store.processOnce("orders.events", record1));
        assertFalse(store.processOnce("orders.events", record2));
        assertFalse(store.processOnce("orders.events", record3));
        assertFalse(store.processOnce("orders.audit", record4));

        assertEquals(3, store.effectCount(101L));
        assertEquals(1, store.effectCount(102L));
        assertEquals(4, store.processedRecordCount());
        assertReplicationInvariants(partition0);
        assertReplicationInvariants(partition1);
        assertReplicationInvariants(partition01);
    }

    @Test
    void shouldResumeWritesAfterIsrRecovery() {
        ReplicatedPartition partition = newPartition(0);
        partition.appendForAcksAll(101, "A");
        partition.appendForAcksAll(101, "B");
        partition.replicateTo("B2", 2);
        assertEquals(0, partition.highWatermark());

        assertReplicationInvariants(partition);
        assertEquals(3, partition.isrSize());
        partition.removeFromIsr("B3");

        assertEquals(2, partition.isrSize());
        assertEquals(2, partition.highWatermark());
        assertEquals(2, partition.readVisible(0, 2).size());

        assertReplicationInvariants(partition);

        partition.removeFromIsr("B2");
        assertEquals(1, partition.isrSize());

        assertThrows(
                IllegalStateException.class,
                () -> partition.appendForAcksAll(103, "C")
                    );
        assertEquals(2, partition.highWatermark());
        assertEquals(2, partition.leaderLeo());

        partition.addToIsr("B2");
        SimRecord cRecord = partition.appendForAcksAll(103, "C");
        assertEquals(2, cRecord.offset());
        assertFalse(partition.isReadyForAcksAll(cRecord));
        assertEquals(3, partition.leaderLeo());
        assertEquals(2, partition.highWatermark());

        assertEquals(
                List.of(0L, 1L),
                offsets(partition.readVisible(0, 10))
                    );
        partition.replicateTo("B2", 3);
        assertEquals(3, partition.highWatermark());
        assertEquals(2, partition.isrSize());
        assertEquals(3, partition.readVisible(0, 10).size());
        assertEquals(List.of(0L, 1L, 2L),
                     partition.readVisible(0, 10).stream().map(SimRecord::offset).toList());
        assertTrue(partition.isReadyForAcksAll(cRecord));

        assertReplicationInvariants(partition);
    }

    @Test
    void shouldKeepTransactionOpenWhenCommitMarkerAppendFails() {
        TransactionalPartition partition = newTxPartition(0);

        partition.appendNonTransactional(101, "A"); // 0

        partition.beginTransaction("T1");

        partition.appendTransactional("T1", 101, "B"); // 1

        partition.appendNonTransactional(102, "C"); // 2

        replicateAll(partition);

        assertTransactionInvariants(partition);
        ConsumerGroupSimulator group = newGroup(
                Map.of(0, new TransactionalPartitionReader(partition, IsolationLevel.READ_COMMITTED)));
        long gen = group.join("C1");
        List<SimRecord> records = group.poll("C1", gen, 0, 10);
        assertEquals(1, records.size());
        assertEquals(0, records.getFirst().offset());
        assertEquals(1, group.position("C1", gen, 0));
        assertEquals(1, partition.lastStableOffset());
        assertEquals(3, partition.highWatermark());
        assertEquals(3, partition.leaderLeo());

        partition.removeFromIsr("B2");
        partition.removeFromIsr("B3");

        assertConsumerInvariants(group, "C1", gen, 0);

        assertThrows(
                IllegalStateException.class,
                () -> partition.commitTransaction("T1")
                    );

        assertEquals(
                TransactionStatus.OPEN,
                partition.transactionStatus("T1")
                    );

        assertEquals(3, partition.leaderLeo());
        assertEquals(3, partition.highWatermark());
        assertEquals(1, partition.lastStableOffset());

        assertTrue(
                group.poll("C1", gen, 0, 10).isEmpty()
                  );

        assertEquals(1, group.position("C1", gen, 0));
        assertNull(group.committedOffset(0));

        assertTransactionInvariants(partition);
        assertConsumerInvariants(group, "C1", gen, 0);
        partition.addToIsr("B2");

        partition.commitTransaction("T1");

        assertEquals(4, partition.leaderLeo());
        assertEquals(3, partition.highWatermark());
        assertEquals(1, partition.lastStableOffset());
        assertEquals(TransactionStatus.COMMITTING, partition.transactionStatus("T1"));
        assertTrue(group.poll("C1", gen, 0, 10).isEmpty());

        partition.replicateTo("B2", 4);
        assertEquals(TransactionStatus.COMMITTED, partition.transactionStatus("T1"));
        assertEquals(
                List.of(1L, 2L),
                offsets(group.poll("C1", gen, 0, 10))
                    );

        assertEquals(4, partition.highWatermark());
        assertEquals(4, partition.lastStableOffset());
        assertEquals(4, partition.leaderLeo());
        assertEquals(4, group.position("C1", gen, 0));
        assertNull(group.committedOffset(0));

        group.commit("C1", gen, 0, 4);
        assertEquals(4, group.committedOffset(0));
        assertTransactionInvariants(partition);
        assertConsumerInvariants(group, "C1", gen, 0);
    }

    @Test
    void shouldContinueConsumingOtherPartitionsWhileTransactionIsOpen() {
        TransactionalPartition partition0 = newTxPartition(0);
        partition0.appendNonTransactional(101, "A");
        partition0.beginTransaction("T1");
        partition0.appendTransactional("T1", 101, "B");
        partition0.appendNonTransactional(101, "C");


        TransactionalPartition partition1 = newTxPartition(1);
        partition1.appendNonTransactional(101, "D");
        partition1.appendNonTransactional(101, "E");
        partition1.appendNonTransactional(101, "F");

        replicateAll(partition0);
        replicateAll(partition1);

        assertTransactionInvariants(partition0);
        assertTransactionInvariants(partition1);

        ConsumerGroupSimulator group = newGroup(
                Map.of(0, new TransactionalPartitionReader(partition0, IsolationLevel.READ_COMMITTED),
                       1, new TransactionalPartitionReader(partition1, IsolationLevel.READ_COMMITTED)
                      ));

        long gen = group.join("C1");

        assertEquals(3, partition0.highWatermark());
        assertEquals(1, partition0.lastStableOffset());
        assertEquals(List.of(0L), offsets(group.poll("C1", gen, 0, 10)));
        assertEquals(1, group.position("C1", gen, 0));
        group.commit("C1", gen, 0, 1);
        assertEquals(1, group.committedOffset(0));

        assertConsumerInvariants(group, "C1", gen, 0);

        assertEquals(3, partition1.highWatermark());
        assertEquals(3, partition1.lastStableOffset());
        assertEquals(List.of(0L, 1L, 2L), offsets(group.poll("C1", gen, 1, 10)));
        assertEquals(3, group.position("C1", gen, 1));
        group.commit("C1", gen, 1, 3);
        assertEquals(3, group.committedOffset(1));

        assertConsumerInvariants(group, "C1", gen, 1);

        partition0.commitTransaction("T1");
        replicateAll(partition0);

        assertTransactionInvariants(partition0);

        assertEquals(List.of(1L, 2L), offsets(group.poll("C1", gen, 0, 10)));
        assertEquals(4, group.position("C1", gen, 0));

        assertTrue(group.poll("C1", gen, 1, 10).isEmpty());
        assertEquals(3, group.position("C1", gen, 1));
        assertEquals(1L, group.committedOffset(0));
        assertEquals(3L, group.committedOffset(1));

        assertConsumerInvariants(group, "C1", gen, 0);
        assertConsumerInvariants(group, "C1", gen, 1);
    }

    @Test
    void shouldDemonstrateDataLossWhenConsumerFallsBehindRetention() {
        ReplicatedPartition partition = newPartition(0);
        partition.appendForAcksAllAt(101, "A", 1000);
        partition.appendForAcksAllAt(102, "B", 1000);
        partition.appendForAcksAllAt(103, "C", 1000);
        partition.appendForAcksAllAt(104, "D", 1000);
        partition.appendForAcksAllAt(105, "E", 1000);
        replicateAll(partition);

        assertReplicationInvariants(partition);

        ConsumerGroupSimulator group = newGroup(Map.of(0, new ReplicatedPartitionReader(partition)));
        long gen = group.join("C1");
        List<SimRecord> records = group.poll("C1", gen, 0, 1);
        assertEquals(1, records.size());
        ProcessingStore store = new ProcessingStore();
        store.processOnce("orders.events", records.getFirst());
        group.commit("C1", gen, 0, 1);

        assertConsumerInvariants(group, "C1", gen, 0);
        group.failConsumer("C1");

        assertEquals(
                2,
                partition.deleteExpiredSegments(5000, 1000)
                    );

        long gen2 = group.join("C2");
        assertEquals(4, partition.logStartOffset());
        assertEquals(5, partition.highWatermark());
        assertEquals(5, partition.leaderLeo());
        assertEquals(4, group.position("C2", gen2, 0));
        assertEquals(1, group.committedOffset(0));

        List<SimRecord> records1 =
                group.poll("C2", gen2, 0, 10);

        assertEquals(
                List.of(4L),
                offsets(records1)
                    );

        assertTrue(
                store.processOnce(
                        TOPIC,
                        records1.getFirst()
                                 )
                  );

        group.commit("C2", gen2, 0, 5);

        assertEquals(1, store.effectCount(101));
        assertEquals(0, store.effectCount(102));
        assertEquals(0, store.effectCount(103));
        assertEquals(0, store.effectCount(104));
        assertEquals(1, store.effectCount(105));

        assertEquals(2, store.processedRecordCount());

        assertEquals(5L, group.committedOffset(0));
        assertEquals(0, group.fetchLag(0));
        assertEquals(0, group.committedLag(0));

        assertReplicationInvariants(partition);
        assertConsumerInvariants(group, "C2", gen2, 0);
    }

    @Test
    void shouldPreserveStateForFreshAndReturningConsumersAfterCompaction() {
        ReplicatedPartition partition = newPartition(0);
        partition.appendForAcksAllAt(101, "CREATED", 1000);
        partition.appendForAcksAllAt(102, "CREATED", 1000);
        partition.appendForAcksAllAt(101, "PAID", 2000);
        partition.appendTombstoneForAcksAllAt(102, 2000);
        partition.appendForAcksAllAt(103, "CREATED", 2200);
        replicateAll(partition);

        assertReplicationInvariants(partition);

        ConsumerGroupSimulator group = new ConsumerGroupSimulator(
                "returning-consumers",
                "orders.state",
                Map.of(0, new ReplicatedPartitionReader(partition))
        );
        long gen = group.join("C1");
        List<SimRecord> records = group.poll("C1", gen, 0, 2);
        List<SimRecord> deliveryHistory = new ArrayList<>(records);
        Map<Long, String> initialState =
                OrderStateRebuilder.rebuildState(deliveryHistory);

        assertEquals(2, initialState.size());
        assertEquals(
                Map.of(
                        101L, "CREATED",
                        102L, "CREATED"
                      ),
                initialState
                    );
        group.commit("C1", gen, 0, 2);

        assertConsumerInvariants(group, "C1", gen, 0);

        group.failConsumer("C1");
        int removed = partition.compactClosedSegments(2500, 1000);
        assertEquals(2, removed);
        assertEquals(0, partition.logStartOffset());
        assertEquals(5, partition.highWatermark());
        assertEquals(5, partition.leaderLeo());

        long gen2 = group.join("C2");

        assertEquals(2, group.position("C2", gen2, 0));

        List<SimRecord> records2 = group.poll("C2", gen2, 0, 10);
        assertEquals(List.of(2L, 3L, 4L), offsets(records2));
        deliveryHistory.addAll(records2);

        Map<Long, String> state = OrderStateRebuilder.rebuildState(deliveryHistory);
        assertEquals(2, state.size());
        assertFalse(state.containsKey(102L));

        assertConsumerInvariants(group, "C2", gen2, 0);

        ConsumerGroupSimulator newGroup = new ConsumerGroupSimulator(
                "fresh-consumers",
                "orders.state",
                Map.of(0, new ReplicatedPartitionReader(partition))
        );

        long genG2 = newGroup.join("C1");
        assertEquals(
                0,
                newGroup.position("C1", genG2, 0)
                    );
        List<SimRecord> records1 = newGroup.poll("C1", genG2, 0, 10);
        assertEquals(3, records1.size());
        assertEquals(List.of(2L, 3L, 4L), offsets(records1));

        assertConsumerInvariants(newGroup, "C1", genG2, 0);
        Map<Long, String> freshState =
                OrderStateRebuilder.rebuildState(records1);

        Map<Long, String> expectedState =
                Map.of(
                        101L, "PAID",
                        103L, "CREATED"
                      );

        assertEquals(expectedState, state);
        assertEquals(expectedState, freshState);

        assertEquals(state, freshState);

        assertFalse(state.containsKey(102L));
        assertFalse(freshState.containsKey(102L));
    }

    @Test
    void shouldDemonstrateStaleStateWhenReturningConsumerMissesTombstone() {
        ReplicatedPartition partition = newPartition(0);
        partition.appendForAcksAllAt(101, "CREATED", 1000);
        partition.appendForAcksAllAt(102, "CREATED", 1000);
        partition.appendForAcksAllAt(101, "PAID", 2000);
        partition.appendTombstoneForAcksAllAt(102, 2000);
        partition.appendForAcksAllAt(103, "CREATED", 2200);
        replicateAll(partition);

        assertReplicationInvariants(partition);

        ConsumerGroupSimulator group = new ConsumerGroupSimulator(
                "returning-consumers",
                "orders.state",
                Map.of(0, new ReplicatedPartitionReader(partition))

        );
        long gen = group.join("C1");
        List<SimRecord> records = group.poll("C1", gen, 0, 2);
        List<SimRecord> deliveryHistory = new ArrayList<>(records);
        Map<Long, String> initialState =
                OrderStateRebuilder.rebuildState(deliveryHistory);

        assertEquals(2, initialState.size());
        group.commit("C1", gen, 0, 2);

        assertConsumerInvariants(group, "C1", gen, 0);

        group.failConsumer("C1");
        int removed = partition.compactClosedSegments(5000, 1000);
        assertEquals(3, removed);
        assertEquals(0, partition.logStartOffset());
        assertEquals(5, partition.highWatermark());
        assertEquals(5, partition.leaderLeo());

        assertReplicationInvariants(partition);

        long gen2 = group.join("C2");
        assertEquals(2, group.position("C2", gen2, 0));
        List<SimRecord> records2 = group.poll("C2", gen2, 0, 10);
        assertEquals(List.of(2L, 4L), offsets(records2));
        deliveryHistory.addAll(records2);

        Map<Long, String> state = OrderStateRebuilder.rebuildState(deliveryHistory);
        assertEquals(3, state.size());
        assertEquals(
                Map.of(
                        101L, "PAID",
                        102L, "CREATED",
                        103L, "CREATED"
                      ),
                state
                    );

        assertEquals(
                5,
                group.position("C2", gen2, 0)
                    );

        assertEquals(2L, group.committedOffset(0));

        group.commit("C2", gen2, 0, 5);

        assertEquals(0, group.fetchLag(0));
        assertEquals(0, group.committedLag(0));
        assertEquals(5L, group.committedOffset(0));
        assertTrue(state.containsKey(102L));

        assertConsumerInvariants(group, "C2", gen2, 0);

        ConsumerGroupSimulator newGroup = new ConsumerGroupSimulator(
                "fresh-consumers",
                "orders.state",
                Map.of(0, new ReplicatedPartitionReader(partition))
        );

        long genG2 = newGroup.join("C1");
        List<SimRecord> records1 = newGroup.poll("C1", genG2, 0, 10);
        assertEquals(2, records1.size());
        assertEquals(List.of(2L, 4L), offsets(records1));
        Map<Long, String> freshState = OrderStateRebuilder.rebuildState(records1);

        assertNotEquals(state, freshState);

        assertEquals(
                "CREATED",
                state.get(102L)
                    );

        assertFalse(freshState.containsKey(102L));

        assertEquals(
                Map.of(
                        101L, "PAID",
                        103L, "CREATED"
                      ),
                freshState
                    );

        List<SimRecord> rebuilt = partition.readVisible(0, 100);
        Map<Long, String> actual = OrderStateRebuilder.rebuildState(rebuilt);
        assertEquals(actual, freshState);

        assertConsumerInvariants(newGroup, "C1", genG2, 0);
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

    private List<Long> offsets(List<SimRecord> records) {
        return records.stream()
                      .map(SimRecord::offset)
                      .toList();
    }

    private ConsumerGroupSimulator newGroup(
            Map<Integer, ? extends ConsumerReadablePartition> readers
                                           ) {
        return new ConsumerGroupSimulator(
                "test-group",
                TOPIC,
                readers
        );
    }

    private void assertReplicationInvariants(ReplicatedPartition partition) {
        assertTrue(partition.logStartOffset() >= 0);
        assertTrue(partition.logStartOffset() <= partition.highWatermark());
        assertTrue(partition.highWatermark() <= partition.leaderLeo());

    }

    private void assertTransactionInvariants(TransactionalPartition partition) {
        assertTrue(partition.logStartOffset() >= 0);
        assertTrue(partition.logStartOffset() <= partition.lastStableOffset());
        assertTrue(partition.lastStableOffset() <= partition.highWatermark());
        assertTrue(partition.highWatermark() <= partition.leaderLeo());
    }

    private void assertConsumerInvariants(
            ConsumerGroupSimulator group,
            String consumerId,
            long generation,
            int partitionId
                                         ) {
        long position = group.position(consumerId, generation, partitionId);
        assertTrue(position >= 0);
        assertTrue(position <= group.visibilityEndOffset(partitionId));

        Long committedOffset = group.committedOffset(partitionId);
        if (committedOffset != null) {
            assertTrue(committedOffset >= 0);
            assertTrue(committedOffset <= position);
        }

    }
}
