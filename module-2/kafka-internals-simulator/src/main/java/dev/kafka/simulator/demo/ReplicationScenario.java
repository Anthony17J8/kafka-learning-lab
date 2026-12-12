package dev.kafka.simulator.demo;

import dev.kafka.simulator.ReplicatedPartition;
import dev.kafka.simulator.SimRecord;

import java.io.PrintStream;

public class ReplicationScenario implements DemoScenario {

    @Override
    public String id() {
        return "replication";
    }

    @Override
    public String title() {
        return "Replication & ISR";
    }

    @Override
    public void run(PrintStream out) {

        ReplicatedPartition partition = DemoSupport.newPartition(0);
        out.println("Replication factor: 3");
        out.println("Min in sync replicas: 2");
        out.println("Producer acknowledgement: acks=all");
        out.println("Leader: B1");
        out.println("Followers: B2, B3");

        out.println("Step 1: Initialize partition");
        printState(out, partition);
        out.println("The partition is empty");

        out.println("Step 2: Append records A and B to the leader");
        partition.appendForAcksAll(101, "A");
        partition.appendForAcksAll(102, "B");
        printState(out, partition);
        out.println("Records exist on the leader but are not yet visible to consumers.");
        out.println("Step 3: Replicate records to B2");
        partition.replicateTo("B2", 2);
        printState(out, partition);
        out.println("B3 is still in ISR and has not replicated the records.");

        out.println("Step 4: Remove lagging replica B3 from ISR");
        partition.removeFromIsr("B3");
        printState(out, partition);
        out.println("All remaining in-sync replicas have caught up. HW advances");

        out.println("Step 5: Remove replica B2 from ISR");
        partition.removeFromIsr("B2");
        printState(out, partition);
        out.println("ISR size is below the required minimum. Existing records remain readable.");


        try {
            out.println("Step 6: Attempt to append record C (orderId=103)");
            partition.appendForAcksAll(103, "C");
            throw new AssertionError(
                    "Append must be rejected"
            );
        } catch (IllegalStateException e) {
            printState(out, partition);
            out.println("Append rejected: " + e.getMessage());
        }

        out.println("Step 7: Restore replica B2 to ISR");
        partition.addToIsr("B2");
        printState(out, partition);
        out.println("The minimum ISR requirement is satisfied. Writes are allowed again.");

        out.println("Step 8: Retry append: record C (orderId=103)");
        SimRecord record = partition.appendForAcksAll(103, "C");
        printState(out, partition);
        printAcknowledgement(out, partition, record);
        out.println("B2 has not replicated record C yet.");

        out.println("Step 9: Replicate record C to B2");
        partition.replicateTo("B2", 3);
        printState(out, partition);
        printAcknowledgement(out, partition, record);
        out.println("Record C is now visible to consumers");
    }

    private void printState(
            PrintStream out,
            ReplicatedPartition partition
                           ) {
        out.printf(
                "Replica LEOs: B1=%d, B2=%d, B3=%d%n",
                partition.replicaLeo("B1"),
                partition.replicaLeo("B2"),
                partition.replicaLeo("B3")
                  );

        out.printf(
                "HW=%d | ISR size=%d%n",
                partition.highWatermark(),
                partition.isrSize()
                  );

        out.printf(
                "Visible offsets: %s%n",
                DemoSupport.offsets(
                        partition.readVisible(0, 100)
                                   )
                  );
    }

    private void printAcknowledgement(
            PrintStream out,
            ReplicatedPartition partition,
            SimRecord record
                                     ) {
        out.printf(
                "Acknowledgement ready for record " +
                        "[key=%d, value=%s, offset=%d]: %b%n",
                record.orderId(),
                record.eventType(),
                record.offset(),
                partition.isReadyForAcksAll(record)
                  );
    }
}
