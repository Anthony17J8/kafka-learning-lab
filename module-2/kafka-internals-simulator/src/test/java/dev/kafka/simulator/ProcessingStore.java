package dev.kafka.simulator;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

public final class ProcessingStore {

    private final Set<RecordId> processedRecords = new HashSet<>();

    private final Map<Long, Integer> effectsByOrder = new HashMap<>();

    public void process(SimRecord record) {
        // Выполнить бизнес-операцию без дедупликации.
        //
        // Увеличить значение effectsByOrder
        // для record.orderId() на единицу.
        Integer newVal = effectsByOrder.computeIfPresent(record.orderId(), (key, val) -> val + 1);
        if (newVal == null) {
            effectsByOrder.put(record.orderId(), 1);
        }
    }

    public boolean processOnce(
            String topic,
            SimRecord record
                              ) {
        // 1. Построить RecordId.
        //
        RecordId recordId = new RecordId(topic, record.partition(), record.offset());
        // 2. Проверить, обрабатывалась ли
        //    эта Kafka-запись ранее.
        //
        // 3. Если обрабатывалась:
        //       вернуть false.
        //
        // 4. Иначе:
        //       выполнить process(record);
        //       сохранить RecordId;
        //       вернуть true.
        //
        // В учебной модели отказ Consumer
        // не происходит внутри этого метода.
        if (processedRecords.contains(recordId)) {
            return false;
        } else {
            process(record);
            processedRecords.add(recordId);
            return true;
        }
    }

    public int effectCount(long orderId) {
        // Вернуть количество бизнес-операций
        // для заказа. Если заказ неизвестен — 0.
        return effectsByOrder.getOrDefault(orderId, 0);
    }

    public int processedRecordCount() {
        // Вернуть количество уникальных
        // идентификаторов в processedRecords.
        return processedRecords.size();
    }
}
