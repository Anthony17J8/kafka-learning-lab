package dev.kafka.simulator.demo;

import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.io.PrintStream;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SimulatorApplicationTest {

    @Test
    void shouldRunAllScenariosSuccessfully() {
        try (
                PrintStream out = new PrintStream(
                        OutputStream.nullOutputStream()
                );

                PrintStream err = new PrintStream(
                        OutputStream.nullOutputStream()
                )
        ) {
            int exitCode = SimulatorApplication.run(
                    new String[]{"all"},
                    out,
                    err
                                                   );

            assertEquals(0, exitCode);
        }
    }
}