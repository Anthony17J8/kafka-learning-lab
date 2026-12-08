package dev.kafka.simulator;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class TransactionalPartition {

    private static final String COMMIT_MARKER =
            "__TX_COMMIT__";

    private static final String ABORT_MARKER =
            "__TX_ABORT__";

    private static final int READ_BATCH_SIZE = 64;

    private final ReplicatedPartition partition;

    private static final class TransactionState {
        final String transactionId;
        Long firstOffset;
        Long markerOffset;
        TransactionStatus status = TransactionStatus.OPEN;

        TransactionState(String transactionId) {
            this.transactionId = transactionId;
        }
    }

    private final Map<String, TransactionState> transactions = new HashMap<>();

    // Offset пользовательской записи -> ID транзакции.
    private final Map<Long, String> transactionByOffset = new HashMap<>();

    // Offsets служебных COMMIT/ABORT markers.
    private final Set<Long> controlOffsets = new HashSet<>();

    public TransactionalPartition(
            int partitionId,
            int segmentCapacity,
            int indexIntervalBytes,
            String leaderId,
            List<String> replicaIds,
            int minInSyncReplicas
                                 ) {
        this.partition = new ReplicatedPartition(
                partitionId,
                segmentCapacity,
                indexIntervalBytes,
                leaderId,
                replicaIds,
                minInSyncReplicas
        );
    }

    public long visibleEndOffset(IsolationLevel isolationLevel) {
        // 1. Проверить isolationLevel != null.
        //
        if (isolationLevel == null) {
            throw new IllegalArgumentException("isolationLeve cannot be null");
        }
        // 2. READ_UNCOMMITTED:
        //       вернуть highWatermark().
        //
        // 3. READ_COMMITTED:
        //       вернуть lastStableOffset().
        return switch (isolationLevel) {
            case READ_UNCOMMITTED -> highWatermark();
            case READ_COMMITTED -> lastStableOffset();
        };
    }

    public long logStartOffset() {
        return partition.logStartOffset();
    }

    public void beginTransaction(String transactionId) {
        // - transactionId не null и не blank.
        // - нельзя повторно использовать тот же ID.
        // - создать TransactionState(OPEN).
        if (transactionId == null || transactionId.isBlank()) {
            throw new IllegalArgumentException("transactionId cannot be null or blank");
        }
        if (transactions.containsKey(transactionId)) {
            throw new IllegalArgumentException("transactionId " + transactionId + " is already exist");
        }
        TransactionState txState = new TransactionState(transactionId);
        transactions.put(transactionId, txState);
    }

    public SimRecord appendNonTransactional(long orderId, String eventType) {
        // - eventType не должен быть служебным.
        // - делегировать appendForAcksAll().
        // - не добавлять offset в transactionByOffset.
        validateBusinessEventType(eventType);
        return partition.appendForAcksAll(orderId, eventType);
    }

    private void validateBusinessEventType(String eventType) {
        if (eventType == null || eventType.isBlank()) {
            throw new IllegalArgumentException(
                    "eventType must not be blank"
            );
        }

        if (COMMIT_MARKER.equals(eventType)
                || ABORT_MARKER.equals(eventType)) {
            throw new IllegalArgumentException(
                    "Reserved eventType"
            );
        }
    }

    public SimRecord appendTransactional(String transactionId, long orderId, String eventType) {
        // - transactionId должен существовать.
        // - состояние должно быть OPEN.
        // - запретить служебный eventType.
        // - добавить запись через ReplicatedPartition.
        // - если firstOffset == null:
        //     сохранить offset первой записи.
        // - связать offset с transactionId.
        TransactionState txState = transactions.get(transactionId);
        if (txState == null) {
            throw new IllegalStateException("Transaction with id " + transactionId + " doesn't exist");
        }
        TransactionStatus txStatus = txState.status;
        if (txStatus != TransactionStatus.OPEN) {
            throw new IllegalStateException(
                    "Transaction with id " + transactionId + " is not opened, but has status " + txState.status);
        }
        validateBusinessEventType(eventType);
        SimRecord record = partition.appendForAcksAll(orderId, eventType);
        if (txState.firstOffset == null) {
            txState.firstOffset = record.offset();
        }
        transactionByOffset.put(record.offset(), transactionId);
        return record;
    }

    public void commitTransaction(String transactionId) {
        // - разрешено только для OPEN.
        // - транзакция должна содержать данные.
        // - append служебного COMMIT_MARKER
        //   через partition.appendForAcksAll().
        // - запомнить markerOffset.
        // - добавить offset в controlOffsets.
        // - перевести в COMMITTING.
        // - вызвать refreshTransactions().
        finishTransaction(transactionId, COMMIT_MARKER, TransactionStatus.COMMITTING);
    }

    public void abortTransaction(String transactionId) {
        // Аналогично COMMIT:
        // - только OPEN с данными.
        // - append ABORT_MARKER.
        // - статус ABORTING.
        // - refreshTransactions().
        finishTransaction(transactionId, ABORT_MARKER, TransactionStatus.ABORTING);
    }

    private void finishTransaction(String transactionId,
                                   String txMarker,
                                   TransactionStatus status) {
        if (!transactions.containsKey(transactionId)) {
            throw new IllegalStateException("Transaction " + transactionId + " doesn't exist");
        }
        TransactionState txState = transactions.get(transactionId);
        if (txState.status != TransactionStatus.OPEN) {
            throw new IllegalStateException("Transaction " + transactionId + " is not opened");
        }
        if (txState.firstOffset == null) {
            throw new IllegalStateException("Cannot finish transaction without records: " + transactionId);
        }
        SimRecord commitRec = partition.appendForAcksAll(0L, txMarker);
        controlOffsets.add(commitRec.offset());
        txState.status = status;
        txState.markerOffset = commitRec.offset();
        refreshTransactions();
    }

    private void refreshTransactions() {
        for (TransactionState txState : transactions.values()) {
            if (txState.status == TransactionStatus.COMMITTING && highWatermark() > txState.markerOffset) {
                txState.status = TransactionStatus.COMMITTED;
            }
            if (txState.status == TransactionStatus.ABORTING && highWatermark() > txState.markerOffset) {
                txState.status = TransactionStatus.ABORTED;
            }
        }
    }

    public void replicateTo(
            String followerId,
            long targetLeo
                           ) {
        partition.replicateTo(followerId, targetLeo);
        refreshTransactions();
    }

    public void removeFromIsr(String followerId) {
        partition.removeFromIsr(followerId);
        refreshTransactions();
    }

    public void addToIsr(String followerId) {
        partition.addToIsr(followerId);
        refreshTransactions();
    }

    public long lastStableOffset() {
        long lso = partition.highWatermark();
        for (TransactionState txState : transactions.values()) {
            if (txState.firstOffset != null && isOpenTx(txState)) {
                lso = Math.min(txState.firstOffset, lso);
            }
        }
        return lso;
    }

    public List<SimRecord> read(
            long offset,
            int maxRecords,
            IsolationLevel isolationLevel
                               ) {
        if (offset < 0) {
            throw new IllegalArgumentException("offset cannot be < 0");
        }
        if (maxRecords <= 0) {
            throw new IllegalArgumentException("maxRecords cannot be <= 0");
        }
        if (isolationLevel == null) {
            throw new IllegalArgumentException("isolationLevel cannot be null");
        }
        if (offset < logStartOffset()) {
            throw new OffsetOutOfRangeException(
                    "Requested offset " + offset
                            + " is below logStartOffset "
                            + logStartOffset()
            );
        }
        long visibleEndOffset = visibleEndOffset(isolationLevel);

        List<SimRecord> result = new ArrayList<>();
        long cursor = offset;

        while (cursor < visibleEndOffset && result.size() < maxRecords) {

            List<SimRecord> batch = partition.readVisible(
                    cursor,
                    READ_BATCH_SIZE
                                                         );

            if (batch.isEmpty()) {
                break;
            }

            for (SimRecord rec : batch) {

                if (rec.offset() >= visibleEndOffset) {
                    return Collections.unmodifiableList(result);
                }

                cursor = rec.offset() + 1;

                if (isUserRecordVisible(rec, isolationLevel)) {
                    result.add(rec);
                }
                if (result.size() == maxRecords) {
                    break;
                }
            }
        }
        return Collections.unmodifiableList(result);
    }

    /**
     * Метод проверяет только принадлежность записи к служебным маркерам и статус транзакции.
     */
    private boolean isUserRecordVisible(
            SimRecord record,
            IsolationLevel isolationLevel) {
        if (controlOffsets.contains(record.offset())) {
            return false;
        }
        if (IsolationLevel.READ_UNCOMMITTED == isolationLevel) {
            return true;
        }
        String tx = transactionByOffset.get(record.offset());
        return tx == null || transactionStatus(tx) == TransactionStatus.COMMITTED;
    }

    public TransactionStatus transactionStatus(String transactionId) {
        // транзакции. Неизвестный ID отклонить.
        TransactionState txState = transactions.get(transactionId);
        if (txState == null) {
            throw new IllegalStateException("Transaction with id " + transactionId + " doesn't exist");
        }
        return txState.status;
    }

    public long highWatermark() {
        return partition.highWatermark();
    }

    public long leaderLeo() {
        return partition.leaderLeo();
    }

    private boolean isOpenTx(TransactionState state) {
        return state.status == TransactionStatus.OPEN
                || state.status == TransactionStatus.COMMITTING
                || state.status == TransactionStatus.ABORTING;
    }
}
