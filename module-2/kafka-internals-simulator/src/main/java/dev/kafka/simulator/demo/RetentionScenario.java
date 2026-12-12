package dev.kafka.simulator.demo;

import dev.kafka.simulator.ConsumerGroupSimulator;
import dev.kafka.simulator.ProcessingStore;
import dev.kafka.simulator.ReplicatedPartition;
import dev.kafka.simulator.ReplicatedPartitionReader;
import dev.kafka.simulator.SimRecord;

import java.io.PrintStream;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

public class RetentionScenario implements DemoScenario {
    @Override
    public String id() {
        return "retention";
    }

    @Override
    public String title() {
        return "Retention & Offset Reset";
    }

    @Override
    public void run(PrintStream out) {
        ReplicatedPartition partition = DemoSupport.newPartition(0);
        partition.appendForAcksAllAt(101, "A", 1000);
        partition.appendForAcksAllAt(102, "B", 1000);
        partition.appendForAcksAllAt(103, "C", 1000);
        partition.appendForAcksAllAt(104, "D", 1000);
        partition.appendForAcksAllAt(105, "E", 1000);

        DemoSupport.replicateAll(partition);
        ReplicatedPartitionReader reader = new ReplicatedPartitionReader(partition);
        ProcessingStore processingStore = new ProcessingStore();
        ConsumerGroupSimulator group = new ConsumerGroupSimulator("G1", "test", Map.of(0, reader));
        long gen = group.join("C1");

        List<SimRecord> records = group.poll("C1", gen, 0, 1);
        records.forEach(rec -> processingStore.processOnce("test", rec));
        group.commit("C1", gen, 0, 1);


        group.failConsumer("C1");

        out.println("Before retention");
        out.printf("  Log start=%d\n", partition.logStartOffset());
        out.printf("  Committed offset=%d\n", group.committedOffset(0));
        out.printf("  HW=%d\n", partition.highWatermark());

        int deleted = partition.deleteExpiredSegments(5000, 1000);
        out.printf("Deleted segments=%d\n", deleted);

        group.join("C2");
        out.println("After retention\n");
        out.printf("  Log start=%d\n", partition.logStartOffset());
        out.printf("  HW=%d\n", partition.highWatermark());
        out.printf("  LEO=%d\n", partition.leaderLeo());

        out.printf("Recovered position=%d\n", group.position("C2", group.generation(), 0));
        List<SimRecord> records1 = group.poll("C2", group.generation(), 0, 1);
        out.printf("Received offsets=%s\n", DemoSupport.offsets(records1));
        SimRecord record = records1.getFirst();
        processingStore.process(record);
        group.commit("C2", group.generation(), 0, record.offset() + 1);

        Map<Boolean, List<Long>> orders = LongStream.range(101, 106)
                                                    .boxed()
                                                    .collect(Collectors.partitioningBy(
                                                            num -> processingStore.effectCount(num) > 0));

        List<Long> processedOrders = orders.get(Boolean.TRUE);
        List<Long> unprocessedOrders = orders.get(Boolean.FALSE);
        out.println();
        out.printf("Processed order IDs=%s\n", processedOrders);
        out.printf("Missed order IDs=%s\n", unprocessedOrders);

        out.println();
        out.printf("Fetch lag=%d\n", group.fetchLag(0));
        out.printf("Committed lag=%d\n", group.committedLag(0));

        out.println();
        out.println("WARNING:");
        out.println("Zero lag does not guarantee that all historical records have been processed.");
    }
}
