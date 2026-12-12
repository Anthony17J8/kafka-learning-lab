package dev.kafka.simulator.demo;

import dev.kafka.simulator.ConsumerReadablePartition;
import dev.kafka.simulator.IsolationLevel;
import dev.kafka.simulator.TransactionalPartition;
import dev.kafka.simulator.TransactionalPartitionReader;

import java.io.PrintStream;

public class TransactionScenario implements DemoScenario {

    @Override
    public String id() {
        return "transactions";
    }

    @Override
    public String title() {
        return "Transaction Visibility";
    }

    @Override
    public void run(PrintStream out) {
        TransactionalPartition partition =
                DemoSupport.newTxPartition(0);

        ConsumerReadablePartition committedReader =
                new TransactionalPartitionReader(
                        partition,
                        IsolationLevel.READ_COMMITTED
                );

        ConsumerReadablePartition uncommittedReader =
                new TransactionalPartitionReader(
                        partition,
                        IsolationLevel.READ_UNCOMMITTED
                );

        partition.appendNonTransactional(101, "A");
        partition.beginTransaction("T1");
        partition.appendTransactional("T1", 101, "B");
        partition.appendNonTransactional(102, "C");
        DemoSupport.replicateAll(partition);

        print(out, "T1", partition, committedReader, uncommittedReader);
        partition.commitTransaction("T1");
        print(out, "T1", partition, committedReader, uncommittedReader);
        DemoSupport.replicateAll(partition);
        print(out, "T1", partition, committedReader, uncommittedReader);

        partition.beginTransaction("T2");
        partition.appendTransactional("T2", 104, "D");
        partition.abortTransaction("T2");
        partition.appendNonTransactional(105, "E");
        DemoSupport.replicateAll(partition);

        print(out, "T2", partition, committedReader, uncommittedReader);
        out.println("Aborted transactional records are hidden from READ_COMMITTED consumers.");
        out.println("Control markers are hidden in both modes.");
    }

    private static void print(PrintStream out,
                              String tx,
                              TransactionalPartition partition,
                              ConsumerReadablePartition committedReader,
                              ConsumerReadablePartition uncommittedReader
                             ) {
        out.printf("""
                   Transaction status %s=%s
                        leo=%d         hw=%d      lso=%d
                   READ COMMITTED   %s
                   READ UNCOMMITTED %s
                   
                   """.formatted(tx,
                                                    partition.transactionStatus(tx),
                                                    partition.leaderLeo(),
                                                    partition.highWatermark(),
                                                    partition.lastStableOffset(),
                                                    DemoSupport.offsets(committedReader.read(0, 10)),
                                                    DemoSupport.offsets(uncommittedReader.read(0, 10))));
    }
}
