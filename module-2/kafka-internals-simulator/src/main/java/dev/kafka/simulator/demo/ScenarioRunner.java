package dev.kafka.simulator.demo;

import java.io.PrintStream;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public final class ScenarioRunner {

    private final List<DemoScenario> scenarios;

    public ScenarioRunner(List<DemoScenario> scenarios) {
        if (scenarios == null || scenarios.isEmpty()) {
            throw new IllegalArgumentException(
                    "Scenarios cannot be null or empty"
            );
        }

        Set<String> ids = new HashSet<>();

        for (DemoScenario scenario : scenarios) {
            if (scenario == null) {
                throw new IllegalArgumentException(
                        "Scenario cannot be null"
                );
            }

            String id = scenario.id();

            if (id == null || id.isBlank()) {
                throw new IllegalArgumentException(
                        "Scenario ID cannot be null or blank"
                );
            }

            if ("all".equals(id) || "--help".equals(id)) {
                throw new IllegalArgumentException(
                        "Reserved scenario ID: " + id
                );
            }

            if (!ids.add(id)) {
                throw new IllegalArgumentException(
                        "Duplicate scenario ID: " + id
                );
            }
        }

        this.scenarios = List.copyOf(scenarios);
    }

    public int run(
            String[] args,
            PrintStream out,
            PrintStream err) {
        if (args.length == 0) {
            printHelp(out);
            return 0;
        }

        if (args.length != 1) {
            err.println("Expected exactly one command.");
            return 2;
        }

        String command = args[0];

        if ("--help".equals(command)) {
            printHelp(out);
            return 0;
        }

        if ("all".equals(command)) {
            for (DemoScenario scenario : scenarios) {
                execute(scenario, out);
            }
            return 0;
        }

        for (DemoScenario scenario : scenarios) {
            if (scenario.id().equals(command)) {
                execute(scenario, out);
                return 0;
            }
        }

        err.println("Unknown scenario: " + command);
        return 2;
    }

    private void execute(
            DemoScenario scenario,
            PrintStream out
                        ) {
        out.printf(
                "%n=== %s | %s ===%n",
                scenario.id(),
                scenario.title()
                  );

        scenario.run(out);
        out.println();
    }

    private void printHelp(PrintStream out) {
        out.println("KAFKA INTERNALS SIMULATOR");
        out.println("Educational in-memory simulation of Apache Kafka internals.");
        out.println("Not a real Kafka broker or a production messaging system.");
        out.println("Usage: java -jar <jar> [command]");
        out.println();

        for (DemoScenario scenario : scenarios) {
            out.printf(
                    "  %-15s %s%n",
                    scenario.id(),
                    scenario.title()
                      );
        }

        out.println("  all             Run all scenarios");
        out.println("  --help          Show help");
    }
}
