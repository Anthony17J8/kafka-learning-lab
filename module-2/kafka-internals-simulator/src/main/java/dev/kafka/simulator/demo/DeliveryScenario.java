package dev.kafka.simulator.demo;

import dev.kafka.simulator.ConsumerGroupSimulator;
import dev.kafka.simulator.ProcessingStore;
import dev.kafka.simulator.ReplicatedPartition;
import dev.kafka.simulator.ReplicatedPartitionReader;
import dev.kafka.simulator.SimRecord;

import java.io.PrintStream;
import java.util.List;
import java.util.Map;

public class DeliveryScenario implements DemoScenario {

    @Override
    public String id() {
        return "delivery";
    }

    @Override
    public String title() {
        return "Delivery Semantics & Idempotency";
    }

    @Override
    public void run(PrintStream out) {
        demonstrateDelivery(DeliveryMode.AT_LEAST_ONCE, out);
        demonstrateDelivery(DeliveryMode.IDEMPOTENT, out);
        demonstrateDelivery(DeliveryMode.AT_MOST_ONCE, out);
    }

    private void demonstrateDelivery(DeliveryMode mode,
                                     PrintStream out) {
        ReplicatedPartition partition = DemoSupport.newPartition(0);
        ReplicatedPartitionReader reader = new ReplicatedPartitionReader(partition);
        ConsumerGroupSimulator group = new ConsumerGroupSimulator("G1", "test", Map.of(0, reader));
        ProcessingStore processingStore = new ProcessingStore();

        partition.appendForAcksAll(101, "A");
        DemoSupport.replicateAll(partition);

        long gen = group.join("C1");
        int deliveries = beforeFail(mode, group, gen, processingStore);
        group.failConsumer("C1");
        long gen2 = group.join("C1");
        deliveries += afterFail(mode, group, gen2, processingStore);


        out.printf("%s\n", mode);
        out.printf("  Deliveries=%d, Business Effects=%d\n",
                   deliveries,
                   processingStore.effectCount(101));
    }

    private static int beforeFail(DeliveryMode mode,
                                  ConsumerGroupSimulator group,
                                  long gen,
                                  ProcessingStore processingStore) {
        List<SimRecord> records = group.poll("C1", gen, 0, 1);
        SimRecord record = records.getFirst();
        switch (mode) {
            case IDEMPOTENT: {
                processingStore.processOnce("test", record);
                break;
            }
            case AT_MOST_ONCE: {
                group.commit("C1", gen, 0, record.offset() + 1);
                break;
            }
            case AT_LEAST_ONCE: {
                processingStore.process(record);
                break;
            }
            default:
                throw new IllegalStateException();
        }
        return records.size();
    }

    private static int afterFail(DeliveryMode mode,
                                 ConsumerGroupSimulator group,
                                 long gen,
                                 ProcessingStore processingStore) {
        List<SimRecord> records = group.poll("C1", gen, 0, 1);
        if (records.isEmpty()) {
            return 0;
        }
        SimRecord record = records.getFirst();
        switch (mode) {
            case IDEMPOTENT: {
                processingStore.processOnce("test", record);
                group.commit("C1", gen, 0, record.offset() + 1);
                break;
            }
            case AT_MOST_ONCE: {
                group.commit("C1", gen, 0, record.offset() + 1);
                processingStore.process(record);
                break;
            }
            case AT_LEAST_ONCE: {
                processingStore.process(record);
                group.commit("C1", gen, 0, record.offset() + 1);
                break;
            }
            default:
                throw new IllegalStateException();
        }
        return records.size();
    }

    private enum DeliveryMode {
        AT_LEAST_ONCE,
        IDEMPOTENT,
        AT_MOST_ONCE
    }
}
