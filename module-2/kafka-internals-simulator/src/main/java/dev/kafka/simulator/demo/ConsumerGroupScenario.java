package dev.kafka.simulator.demo;

import dev.kafka.simulator.ConsumerGroupSimulator;
import dev.kafka.simulator.ReplicatedPartition;
import dev.kafka.simulator.ReplicatedPartitionReader;
import dev.kafka.simulator.SimRecord;

import java.io.PrintStream;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class ConsumerGroupScenario implements DemoScenario {

    @Override
    public String id() {
        return "consumers";
    }

    @Override
    public String title() {
        return "Consumer Groups & Rebalance";
    }

    @Override
    public void run(PrintStream out) {
        ReplicatedPartition p0 = DemoSupport.newPartition(0);
        ReplicatedPartition p1 = DemoSupport.newPartition(1);
        ReplicatedPartition p2 = DemoSupport.newPartition(2);
        ReplicatedPartition p3 = DemoSupport.newPartition(3);

        p0.appendForAcksAll(101, "A");
        p1.appendForAcksAll(101, "A");
        p2.appendForAcksAll(101, "A");
        p3.appendForAcksAll(101, "A");

        p0.appendForAcksAll(101, "B");
        p1.appendForAcksAll(101, "B");
        p2.appendForAcksAll(101, "B");
        p3.appendForAcksAll(101, "B");

        p0.appendForAcksAll(101, "C");
        p1.appendForAcksAll(101, "C");
        p2.appendForAcksAll(101, "C");
        p3.appendForAcksAll(101, "C");

        DemoSupport.replicateAll(p0);
        DemoSupport.replicateAll(p1);
        DemoSupport.replicateAll(p2);
        DemoSupport.replicateAll(p3);

        ReplicatedPartitionReader reader0 = new ReplicatedPartitionReader(p0);
        ReplicatedPartitionReader reader1 = new ReplicatedPartitionReader(p1);
        ReplicatedPartitionReader reader2 = new ReplicatedPartitionReader(p2);
        ReplicatedPartitionReader reader3 = new ReplicatedPartitionReader(p3);

        ConsumerGroupSimulator group = new ConsumerGroupSimulator("G1", "topic",
                                                                  Map.of(
                                                                          0, reader0,
                                                                          1, reader1,
                                                                          2, reader2,
                                                                          3, reader3));

        long gen = group.join("C1");
        out.printf("C1 assignment=%s\n", sortedPartitions(group.partitionsFor("C1")));

        List<SimRecord> records = group.poll("C1", gen, 0, 2);
        group.commit("C1", gen, 0, 1);

        out.printf(
                "C1 received offsets=%s%n",
                DemoSupport.offsets(records)
                  );

        out.printf(
                "C1 position=%d%n",
                group.position("C1", gen, 0)
                  );

        out.printf(
                "Committed offset=%d%n",
                group.committedOffset(0)
                  );

        long gen2 = group.join("C2");
        out.printf("C2 joined. Generation=%d\n", gen2);

        out.printf("C1 assignment=%s\n", sortedPartitions(group.partitionsFor("C1")));
        out.printf("C2 assignment=%s\n", sortedPartitions(group.partitionsFor("C2")));


        try {
            group.poll("C1", gen, 0, 1);
            throw new AssertionError();
        } catch (IllegalStateException exc) {
            out.println("Stale generation poll: REJECTED");
        }

        try {
            group.commit("C1", gen, 0, 2);
            throw new AssertionError();
        } catch (IllegalStateException exc) {
            out.println("Stale generation commit: REJECTED");
        }

        group.failConsumer("C1");
        out.printf("C1 failed. Generation=%d\n", group.generation());

        out.printf("C2 assignment=%s\n", sortedPartitions(group.partitionsFor("C2")));

        out.printf("Recovered position=%d\n", group.position("C2", group.generation(), 0));

        List<SimRecord> records1 = group.poll("C2", group.generation(), 0, 2);
        out.printf("Redelivered offsets=%s\n", DemoSupport.offsets(records1));
        out.printf("Position=%d\n", group.position("C2", group.generation(), 0));
        out.printf(
                "Committed offset=%d%n",
                group.committedOffset(0)
                  );
    }

    private static List<Integer> sortedPartitions(Set<Integer> parts) {
        return parts.stream().sorted().toList();
    }
}
