package dev.kafka.simulator.demo;

import dev.kafka.simulator.ConsumerGroupSimulator;
import dev.kafka.simulator.OrderStateRebuilder;
import dev.kafka.simulator.ReplicatedPartition;
import dev.kafka.simulator.ReplicatedPartitionReader;
import dev.kafka.simulator.SimRecord;

import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.stream.Collectors;

public class CompactionScenario implements DemoScenario {

    @Override
    public String id() {
        return "compaction";
    }

    @Override
    public String title() {
        return "Compaction & Materialized View";
    }

    @Override
    public void run(PrintStream out) {
        out.println("--- Tombstone retained ---");
        demonstrateCompaction(2500, out);

        out.println();

        out.println("--- Tombstone expired ---");
        demonstrateCompaction(5000, out);

        out.println();
        out.println("Conclusion:");
        out.println(
                "Zero consumer lag does not guarantee " +
                        "consistent materialized state."
                   );
    }


    private void demonstrateCompaction(
            long nowMs,
            PrintStream out
                                      ) {
        ReplicatedPartition partition =
                DemoSupport.newPartition(0);

        partition.appendForAcksAllAt(101, "CREATED", 1000);
        partition.appendForAcksAllAt(102, "CREATED", 1000);
        partition.appendForAcksAllAt(101, "PAID", 2000);
        partition.appendTombstoneForAcksAllAt(102, 2000);
        partition.appendForAcksAllAt(103, "CREATED", 2200);

        DemoSupport.replicateAll(partition);

        String topic = "orders.state";

        ConsumerGroupSimulator returningGroup =
                new ConsumerGroupSimulator(
                        "returning-consumers",
                        topic,
                        Map.of(
                                0,
                                new ReplicatedPartitionReader(partition)
                              )
                );

        long gen1 = returningGroup.join("C1");

        // Preserve previously processed records.
        List<SimRecord> history = new ArrayList<>(
                returningGroup.poll("C1", gen1, 0, 2)
        );

        out.printf(
                "Initial state=%s%n",
                new TreeMap<>(
                        OrderStateRebuilder.rebuildState(history)
                )
                  );

        returningGroup.commit(
                "C1",
                gen1,
                0,
                returningGroup.position("C1", gen1, 0)
                             );

        returningGroup.failConsumer("C1");

        out.printf(
                "Before compaction: %s%n",
                DemoSupport.offsets(
                        partition.readVisible(0, 100)
                                   )
                  );

        int removed = partition.compactClosedSegments(
                nowMs,
                1000
                                                     );

        out.printf("Removed records=%d%n", removed);

        out.printf(
                "Remaining offsets=%s%n",
                DemoSupport.offsets(
                        partition.readVisible(0, 100)
                                   )
                  );

        // Resume processing after compaction.
        long gen2 = returningGroup.join("C2");

        List<SimRecord> remaining =
                returningGroup.poll("C2", gen2, 0, 10);

        history.addAll(remaining);

        Map<Long, String> returningState =
                OrderStateRebuilder.rebuildState(history);

        returningGroup.commit(
                "C2",
                gen2,
                0,
                returningGroup.position("C2", gen2, 0)
                             );

        // Independent consumer with no prior state.
        ConsumerGroupSimulator freshGroup =
                new ConsumerGroupSimulator(
                        "fresh-consumers",
                        topic,
                        Map.of(
                                0,
                                new ReplicatedPartitionReader(partition)
                              )
                );

        long freshGen = freshGroup.join("F1");

        List<SimRecord> freshRecords =
                freshGroup.poll("F1", freshGen, 0, 10);

        Map<Long, String> freshState =
                OrderStateRebuilder.rebuildState(freshRecords);

        freshGroup.commit(
                "F1",
                freshGen,
                0,
                freshGroup.position("F1", freshGen, 0)
                         );

        out.printf(
                "Returning state=%s%n",
                new TreeMap<>(returningState)
                  );

        out.printf(
                "Fresh state=%s%n",
                new TreeMap<>(freshState)
                  );

        boolean statesEqual =
                returningState.equals(freshState);

        out.printf("States equal=%b%n", statesEqual);

        out.printf(
                "Returning committed lag=%d%n",
                returningGroup.committedLag(0)
                  );

        if (!statesEqual) {
            out.println("Observation:");
            out.println(
                    "The returning consumer missed the expired tombstone."
                       );

            demonstrateFullRebuild(
                    partition,
                    freshState,
                    out
                                  );
        }
    }


    private void demonstrateFullRebuild(ReplicatedPartition partition,
                                        Map<Long, String> freshState,
                                        PrintStream out) {
        out.println();
        out.println("--- Full state rebuild ---");

        List<SimRecord> replayRecords =
                partition.readVisible(
                        partition.logStartOffset(),
                        100
                                     );

        Map<Long, String> rebuiltState =
                OrderStateRebuilder.rebuildState(replayRecords);

        out.printf(
                "Replayed offsets=%s%n",
                DemoSupport.offsets(replayRecords)
                  );

        out.printf(
                "Rebuilt state=%s%n",
                new TreeMap<>(rebuiltState)
                  );

        out.printf(
                "States equal after rebuild=%b%n",
                rebuiltState.equals(freshState)
                  );
    }
}
