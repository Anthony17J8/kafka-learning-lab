package dev.kafka.simulator;

import java.util.List;
import java.util.function.Supplier;

public class ReplicatedPartition {

    private final PartitionLog leaderLog;
    private final ReplicaState replicaState;

    public ReplicatedPartition(
            int partitionId,
            int segmentCapacity,
            int indexIntervalBytes,
            String leaderId,
            List<String> replicaIds,
            int minInSyncReplicas) {
        // Создать PartitionLog и ReplicaState.
        // Первоначально LEO каждой реплики = 0.
        // HW = 0.
        this.leaderLog = new PartitionLog(partitionId, segmentCapacity, indexIntervalBytes);
        this.replicaState = new ReplicaState(leaderId, replicaIds, minInSyncReplicas);
    }

    private SimRecord appendWithReplication(
            Supplier<SimRecord> appendOperation
                                           ) {
        if (!replicaState.hasMinIsr()) {
            throw new IllegalStateException(
                    "ISR less than minInSyncReplicas"
            );
        }

        SimRecord record = appendOperation.get();

        replicaState.onLeaderAppend(leaderLog.nextOffset());

        return record;
    }

    public SimRecord appendForAcksAll(long orderId, String eventType) {
        return appendWithReplication(() -> leaderLog.append(orderId, eventType));
    }

    public SimRecord appendForAcksAllAt(
            long orderId,
            String eventType,
            long timestampMs) {
        return appendWithReplication(() -> leaderLog.appendAt(orderId, eventType, timestampMs));
    }

    public SimRecord appendTombstoneForAcksAllAt(
            long orderId,
            long timestampMs) {
        return appendWithReplication(() -> leaderLog.appendTombstoneAt(orderId, timestampMs));
    }

    public void replicateTo(
            String followerId,
            long targetLeo) {
        // Делегировать в ReplicaState.
        replicaState.replicateTo(followerId, targetLeo);
    }

    public void removeFromIsr(String followerId) {
        // Делегировать в ReplicaState.
        replicaState.removeFromIsr(followerId);
    }

    public void addToIsr(String followerId) {
        // Делегировать в ReplicaState.
        replicaState.addToIsr(followerId);
    }

    public boolean isReadyForAcksAll(SimRecord record) {
        // true только если:
        // - record принадлежит этой Partition
        // - число ISR >= minInSyncReplicas
        // - HW > record.offset
        //
        // Это проверка ТЕКУЩЕЙ готовности,
        // а не сохранённый исторический
        // результат подтверждения Producer.
        if (record == null) {
            return false;
        }

        if (record.offset() < leaderLog.logStartOffset()) {
            return false;
        }

        if (record.partition() != leaderLog.getPartitionId()) {
            return false;
        }

        if (!replicaState.hasMinIsr()
                || record.offset() < 0
                || record.offset() >= replicaState.highWatermark()) {
            return false;
        }

        List<SimRecord> found = leaderLog.readFrom(record.offset(), 1);

        return !found.isEmpty() && found.getFirst().equals(record);
    }

    public List<SimRecord> readVisible(long offset, int maxRecords) {
        // 1. Проверить offset >= 0, maxRecords > 0.
        // 2. Использовать существующий
        //    PartitionLog.readFrom().
        // 3. Вернуть не более maxRecords записей,
        //    у которых record.offset < HW.
        // 4. Не выдавать записи, которые физически
        //    есть у Leader, но ещё не достигли HW.
        //
        // На этапе C1 это READ_UNCOMMITTED.
        // LSO пока не учитываем.
        if (offset < 0 || maxRecords <= 0) {
            throw new IllegalArgumentException(
                    "invalid values for offset or maxRecords: " + offset + ", " + maxRecords);
        }
        List<SimRecord> records = leaderLog.readFrom(offset, maxRecords);
        return records.stream()
                      .filter(rec -> rec.offset() < replicaState.highWatermark())
                      .toList();
    }

    public int compactClosedSegments(
            long nowMs,
            long deleteRetentionMs
                                    ) {
        requireFullyReplicatedLog();

        return leaderLog.compactClosedSegments(
                nowMs,
                deleteRetentionMs
                                              );
    }

    public int deleteExpiredSegments(
            long nowMs,
            long retentionMs
                                    ) {
        requireFullyReplicatedLog();

        return leaderLog.deleteExpiredSegments(
                nowMs,
                retentionMs
                                              );
    }

    public int enforceRetentionBytes(long retentionBytes) {
        requireFullyReplicatedLog();

        return leaderLog.enforceRetentionBytes(
                retentionBytes
                                              );
    }

    public long logStartOffset() {
        return leaderLog.logStartOffset();
    }

    private void requireFullyReplicatedLog() {
        if (highWatermark() != leaderLeo()) {
            throw new IllegalStateException(
                    "Log must be fully replicated before cleanup"
            );
        }
    }

    public long leaderLeo() {
        return replicaState.leaderLeo();
    }

    public long highWatermark() {
        return replicaState.highWatermark();
    }

    public long replicaLeo(String replicaId) {
        return replicaState.replicaLeo(replicaId);
    }

    public int isrSize() {
        return replicaState.isr().size();
    }
}
