package dev.kafka.simulator.demo;

import java.io.PrintStream;
import java.util.List;

public final class SimulatorApplication {

    private SimulatorApplication() {
    }

    public static void main(String[] args) {
        int exitCode = run(args, System.out, System.err);

        if (exitCode != 0) {
            System.exit(exitCode);
        }
    }

    public static int run(
            String[] args,
            PrintStream out,
            PrintStream err
                         ) {
        ScenarioRunner runner = new ScenarioRunner(
                List.of(
                        new StorageScenario(),
                        new ReplicationScenario(),
                        new TransactionScenario(),
                        new ConsumerGroupScenario(),
                        new DeliveryScenario(),
                        new RetentionScenario(),
                        new CompactionScenario()
                       )
        );

        return runner.run(args, out, err);
    }
}