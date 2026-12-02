
package dev.kafka.simulator;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

public class ConsumerGroupSimulator {

    private final String groupId;
    private final String topic;
    private final IsolationLevel isolationLevel;

    private final Map<Integer, ConsumerReadablePartition> partitions;

    private final Set<String> members = new TreeSet<>();

    private final Map<Integer, String> assignments = new HashMap<>();

    private final Map<Integer, Long> positions = new HashMap<>();

    private final Map<Integer, Long> committedOffsets = new HashMap<>();

    private long generation = 0;

    public ConsumerGroupSimulator(
            String groupId,
            String topic,
            Map<Integer, ? extends ConsumerReadablePartition> partitions
                                 ) {
        this(groupId, topic, partitions, IsolationLevel.READ_UNCOMMITTED);
    }

    public ConsumerGroupSimulator(String groupId, String topic,
                                  Map<Integer, ? extends ConsumerReadablePartition> partitions,
                                  IsolationLevel isolationLevel) {
        // - groupId и topic не должны быть blank.
        // - partitions не должен быть null или пустым.
        // - Partition IDs должны быть >= 0.
        // - Partition значения не должны быть null.
        // - сохранить защитную копию partitions.
        validateNotEmpty(groupId, "groupId");
        validateNotEmpty(topic, "topic");
        validateNotNull(partitions, "partitions");
        validatePartitions(partitions);
        validateNotNull(isolationLevel, "isolationLevel");
        this.groupId = groupId;
        this.topic = topic;
        this.isolationLevel = isolationLevel;
        this.partitions = Map.copyOf(partitions);
    }

    public long join(String consumerId) {
        // - проверить consumerId.
        validateNotEmpty(consumerId, "consumerId");
        // - запретить повторное присоединение
        //   того же consumerId.
        if (members.contains(consumerId)) {
            throw new IllegalArgumentException("Consumer with id " + consumerId + " is already added to the group");
        }
        // - добавить Consumer в members.
        members.add(consumerId);
        // - выполнить rebalance().
        rebalance();
        // - вернуть новую generation.
        return generation();
    }

    public void failConsumer(String consumerId) {
        // - consumerId должен существовать в members.
        if (!members.contains(consumerId)) {
            throw new IllegalArgumentException("Consumer with id " + consumerId + " is not member of group " + groupId);
        }
        // - удалить Consumer из members.
        members.remove(consumerId);
        // - выполнить rebalance().
        rebalance();
        // - committedOffsets НЕ очищать.
    }

    private void rebalance() {
        //
        // 1. Запомнить старые assignments
        //    и positions.
        //
        Map<Integer, Long> positionSnapshot = Map.copyOf(positions);
        Map<Integer, String> assignmentSnapshot = Map.copyOf(assignments);
        // 2. Увеличить generation.
        generation++;
        //
        // 3. Пересчитать assignments по правилам
        //    Round Robin.
        //
        List<Integer> partitionNumbers = partitions.keySet()
                                                   .stream()
                                                   .sorted()
                                                   .toList();

        List<String> sortedConsumers = new ArrayList<>(members);


        Map<Integer, String> newAssignments = new HashMap<>();
        Map<Integer, Long> newPositions = new HashMap<>();

        // 4. Для каждой Partition:
        //
        //    Если владелец НЕ изменился:
        //        сохранить прежнюю position.
        //
        //    Если владелец изменился:
        //        position = committedOffset,
        //        а если его нет — 0.
        //
        if (!sortedConsumers.isEmpty()) {
            for (int i = 0; i < partitionNumbers.size(); i++) {
                int partitionId = partitionNumbers.get(i);
                String consumer = sortedConsumers.get(i % sortedConsumers.size());
                newAssignments.put(partitionId, consumer);
                if (!consumer.equals(assignmentSnapshot.get(partitionId))) {
                    long committed = committedOffsets.getOrDefault(partitionId, 0L);
                    long startOffset = partitions.get(partitionId).logStartOffset();
                    newPositions.put(partitionId, Math.max(committed, startOffset));
                } else {
                    newPositions.put(partitionId, positionSnapshot.get(partitionId));
                }
            }
            // 5. Если members пуст:
            //    assignments и positions пустые,
            //    committedOffsets сохраняются.
            assignments.clear();
            assignments.putAll(newAssignments);
            positions.clear();
            positions.putAll(newPositions);

        } else {
            positions.clear();
            assignments.clear();
        }
    }


    public List<SimRecord> poll(
            String consumerId,
            long expectedGeneration,
            int partitionId,
            int maxRecords) {
        //
        // 1. Проверить maxRecords > 0.
        //
        if (maxRecords <= 0) {
            throw new IllegalArgumentException("maxRecords cannot be <= 0");
        }
        // 2. Получить текущую position,
        //    используя существующую проверку:
        //    - generation;
        //    - membership;
        //    - ownership.
        //
        long curPos = position(consumerId, expectedGeneration, partitionId);
        // 3. Получить ConsumerReadablePartition.
        //
        ConsumerReadablePartition partition = partitions.get(partitionId);
        // 4. Применить earliest reset,
        //    если position < logStartOffset.
        //
        if (curPos < partition.logStartOffset()) {
            curPos = partition.logStartOffset();
        }
        // 5. Получить visibleEndOffset
        //    для текущего isolationLevel.
        //
        long visibleEndOffset = partition.visibleEndOffset(isolationLevel);
        // 6. Вызвать partition.read().
        //
        List<SimRecord> records = partition.read(curPos, maxRecords, isolationLevel);
        // 7. Вычислить новую position:
        //
        //    Если records.size() == maxRecords:
        //        lastReturnedOffset + 1.
        //
        //    Иначе:
        //        max(currentPosition, visibleEndOffset).
        //
        // 8. Сохранить новую position.
        if (records.size() == maxRecords) {
            positions.put(partitionId, records.getLast().offset() + 1);
        } else {
            positions.put(partitionId, Math.max(curPos, visibleEndOffset));
        }
        // 9. НЕ изменять committed offset.
        //
        // 10. Вернуть records.
        return records;
    }

    public void commit(
            String consumerId,
            long expectedGeneration,
            int partitionId,
            long nextOffset) {
        // - проверить generation и владельца.
        long position = position(consumerId, expectedGeneration, partitionId);
        // - nextOffset >= 0.
        // - nextOffset <= текущей position.
        if (nextOffset < 0 || nextOffset > position) {
            throw new IllegalArgumentException("nextOffset cannot be < 0 or > position");
        }
        // - запретить уменьшать ранее сохранённый
        //   committedOffset в нашей модели.
        // - сохранить nextOffset в committedOffsets.
        Long co = committedOffset(partitionId);
        if (co != null && nextOffset < co) {
            throw new IllegalArgumentException("nextOffset cannot be less than previous value");
        }
        committedOffsets.put(partitionId, nextOffset);
        //
        // ВНИМАНИЕ:
        // метод НЕ знает, завершилась ли
        // бизнес-обработка.
        // Корректный момент commit определяет
        // вызывающее приложение.
    }

    public long position(
            String consumerId,
            long expectedGeneration,
            int partitionId
                        ) {
        // - проверить generation и владельца.
        // - вернуть positions.get(partitionId).
        // - проверить generation.
        if (generation != expectedGeneration) {
            throw new IllegalStateException(
                    "Expected generation: " + expectedGeneration + ", actual: " + generation);
        }
        // - Consumer должен быть активным.
        if (!members.contains(consumerId)) {
            throw new IllegalArgumentException("No active consumer with id " + consumerId);
        }
        // - Consumer должен владеть Partition.
        String cons = assignments.get(partitionId);
        if (cons == null || !cons.equals(consumerId)) {
            throw new IllegalArgumentException("There is no consumer for partition or consumer is incorrect");
        }
        // - взять текущую position.
        return positions.get(partitionId);
    }

    public Long committedOffset(int partitionId) {
        // - проверить существование Partition.
        if (!partitions.containsKey(partitionId)) {
            throw new IllegalArgumentException("Partition with id " + partitionId + " doesn't exist");
        }
        // - вернуть сохранённый offset,
        //   либо null, если commit ещё не было.
        return committedOffsets.get(partitionId);
    }

    public Set<Integer> partitionsFor(String consumerId) {
        // - вернуть назначенные Consumer Partitions.
        // - неизвестный Consumer отклонить.
        // - вернуть защитную копию результата.
        if (!members.contains(consumerId)) {
            throw new IllegalArgumentException(
                    "Unknown consumer: " + consumerId
            );
        }
        Set<Integer> result = new HashSet<>();
        for (Map.Entry<Integer, String> entry : assignments.entrySet()) {
            if (entry.getValue().equals(consumerId)) {
                result.add(entry.getKey());
            }
        }
        return result;
    }

    public String ownerOf(int partitionId) {
        // - вернуть текущего владельца.
        // - если нет активного владельца,
        //   допускается null.
        // - неизвестную Partition отклонить.

        if (!partitions.containsKey(partitionId)) {
            throw new IllegalArgumentException("partitionId " + partitionId + " doesn't exist");
        }
        return assignments.get(partitionId);
    }

    public long fetchLag(int partitionId) {
        ConsumerReadablePartition partition = requirePartition(partitionId);
        long visibleEndOffset = partition.visibleEndOffset(isolationLevel);
        String consumerId = assignments.get(partitionId);
        if (consumerId == null) {
            throw new IllegalStateException("There is no assignment for partition " + partitionId);
        }
        return Math.max(0, visibleEndOffset - position(consumerId, generation, partitionId));
    }

    public long committedLag(int partitionId) {
        ConsumerReadablePartition partition = requirePartition(partitionId);
        long committed = Optional.ofNullable(committedOffset(partitionId))
                                 .orElse(partition.logStartOffset());
        long effectiveCommittedOffset = Math.max(committed, partition.logStartOffset());
        return Math.max(0, partition.visibleEndOffset(isolationLevel) - effectiveCommittedOffset);
    }

    public long visibilityEndOffset(int partitionId) {
        ConsumerReadablePartition partition = requirePartition(partitionId);
        return partition.visibleEndOffset(isolationLevel);
    }

    public long generation() {
        return generation;
    }

    private void validateNotNull(Object obj, String label) {
        if (obj == null) {
            throw new IllegalArgumentException(label + " cannot be null");
        }
    }

    private ConsumerReadablePartition requirePartition(
            int partitionId
                                                      ) {
        ConsumerReadablePartition partition =
                partitions.get(partitionId);

        if (partition == null) {
            throw new IllegalArgumentException(
                    "Unknown partition: " + partitionId
            );
        }

        return partition;
    }

    private void validateNotEmpty(String str, String label) {
        validateNotNull(str, label);
        if (str.trim().isEmpty()) {
            throw new IllegalArgumentException(label + " cannot be empty");
        }
    }

    private static void validatePartitions(Map<Integer, ? extends ConsumerReadablePartition> partitions) {
        if (partitions.isEmpty()) {
            throw new IllegalArgumentException("partitions cannot be empty");
        }
        boolean hasInvalidPartition = partitions.keySet()
                                                .stream()
                                                .anyMatch(val -> val < 0);
        if (hasInvalidPartition) {
            throw new IllegalArgumentException("partition has invalid value < 0");
        }
    }
}
