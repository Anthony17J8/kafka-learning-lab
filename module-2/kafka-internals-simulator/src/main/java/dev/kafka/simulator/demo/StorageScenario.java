
package dev.kafka.simulator.demo;

import dev.kafka.simulator.*;

import java.io.PrintStream;
import java.util.List;

public final class StorageScenario implements DemoScenario {

    @Override
    public String id() {
        return "storage";
    }

    @Override
    public String title() {
        return "Partitioning & Segmented Log";
    }

    @Override
    public void run(PrintStream out) {
        Topic topic = new Topic(3, 2);

        topic.publish(101, "CREATED");
        topic.publish(102, "CREATED");
        topic.publish(103, "CREATED");
        topic.publish(101, "PAID");
        topic.publish(102, "PAID");
        topic.publish(103, "PAID");
        topic.publish(101, "COMPLETED");

        for (int i = 0; i < topic.partitionCount(); i++) {
            PartitionLog log = topic.partition(i);

            out.printf(
                    "Partition %d | LEO=%d | segments=%d%n",
                    i,
                    log.nextOffset(),
                    log.segments().size()
                      );

            for (LogSegment segment : log.segments()) {
                out.printf(
                        "  Segment base=%d | records=%d | bytes=%d%n",
                        segment.baseOffset(),
                        segment.size(),
                        segment.sizeBytes()
                          );

                for (SimRecord record : segment.records()) {
                    out.printf(
                            "    offset=%d key=%d value=%s%n",
                            record.offset(),
                            record.orderId(),
                            record.eventType()
                              );
                }
            }
        }

        demonstrateSparseIndex(out);
    }

    private void demonstrateSparseIndex(PrintStream out) {
        PartitionLog log = new PartitionLog(0, 6, 50);

        for (int i = 0; i < 6; i++) {
            log.appendAt(101, "A", 1000 + i);
        }

        LogSegment first = log.segments().getFirst();
        List<IndexEntry> indexEntries = first.indexEntries();
        out.println("Sparse Offset Index");

        for (IndexEntry ie : indexEntries) {
            out.printf("  relativeOffset=%d bytePosition=%d\n", ie.relativeOffset(), ie.positionBytes());
        }

        out.println();
        long offset = 3;
        int maxRecords = 2;
        ReadResult readResult = log.readFromWithStats(offset, maxRecords);
        out.printf("Requested offset=%d, maxRecords=%d\n", offset, maxRecords);
        out.printf("Returned offsets=%s\n", DemoSupport.offsets(readResult.records()));
        out.printf("Scanned records=%d", readResult.scannedRecords());
    }
}
