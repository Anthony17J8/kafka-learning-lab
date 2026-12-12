package dev.kafka.simulator.demo;

import java.io.PrintStream;

public interface DemoScenario {

    String id();

    String title();

    void run(PrintStream out);
}
