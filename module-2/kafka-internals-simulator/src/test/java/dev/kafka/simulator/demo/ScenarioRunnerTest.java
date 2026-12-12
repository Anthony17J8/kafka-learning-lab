package dev.kafka.simulator.demo;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ScenarioRunnerTest {

    @Test
    void shouldPrintHelpWithoutRunningScenarios() {
        TestScenario testScenario = new TestScenario("test");
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        PrintStream out = new PrintStream(baos);
        ByteArrayOutputStream baosErr = new ByteArrayOutputStream();
        PrintStream err = new PrintStream(baosErr);
        ScenarioRunner runner = new ScenarioRunner(List.of(testScenario));
        int exitCode = runner.run(new String[]{}, out, err);
        assertEquals(0, exitCode);
        assertEquals(0, testScenario.executions());
        String menu = baos.toString();
        assertTrue(menu.contains("KAFKA INTERNALS SIMULATOR"));
        assertTrue(baosErr.toString().isEmpty());

        assertEquals(menu, baos.toString());
        baos.reset();
        baosErr.reset();

        int helpCode = runner.run(
                new String[]{"--help"},
                out,
                err
                                 );

        assertEquals(0, helpCode);
        assertEquals(0, testScenario.executions());
        assertTrue(baosErr.toString().isEmpty());
    }

    @Test
    void shouldRejectInvalidCommands() {
        TestScenario testScenario = new TestScenario("test");
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        PrintStream out = new PrintStream(baos);
        ByteArrayOutputStream baosErr = new ByteArrayOutputStream();
        PrintStream err = new PrintStream(baosErr);
        ScenarioRunner runner = new ScenarioRunner(List.of(testScenario));
        int exitCode = runner.run(new String[]{"unknown"}, out, err);
        assertEquals(2, exitCode);
        assertEquals(0, testScenario.executions());
        assertTrue(baos.toString().isEmpty());
        assertFalse(baosErr.toString().isEmpty());

        baos.reset();
        baosErr.reset();

        exitCode = runner.run(
                new String[]{"test", "another"},
                out,
                err
                             );

        assertEquals(2, exitCode);
        assertEquals(0, testScenario.executions());
        assertTrue(baos.toString().isEmpty());
        assertFalse(baosErr.toString().isEmpty());
    }


    @Test
    void shouldRunOnlySelectedScenario() {
        TestScenario first = new TestScenario("first");
        TestScenario second = new TestScenario("second");
        TestScenario third = new TestScenario("third");

        ScenarioRunner runner = new ScenarioRunner(
                List.of(first, second, third)
        );

        ByteArrayOutputStream stdout =
                new ByteArrayOutputStream();

        ByteArrayOutputStream stderr =
                new ByteArrayOutputStream();

        try (
                PrintStream out = new PrintStream(stdout);
                PrintStream err = new PrintStream(stderr)
        ) {
            int exitCode = runner.run(
                    new String[]{"second"},
                    out,
                    err
                                     );

            assertEquals(0, exitCode);

            assertEquals(0, first.executions());
            assertEquals(1, second.executions());
            assertEquals(0, third.executions());

            assertTrue(stderr.toString().isEmpty());
        }
    }

    @Test
    void shouldRunAllScenariosInRegistrationOrder() {

        // Arrange
        List<String> executionOrder = new ArrayList<>();

        TestScenario first =
                new TestScenario("test1", executionOrder);

        TestScenario second =
                new TestScenario("test2", executionOrder);

        TestScenario third =
                new TestScenario("test3", executionOrder);

        ScenarioRunner runner = new ScenarioRunner(
                List.of(first, second, third)
        );

        try (
                PrintStream out = new PrintStream(
                        OutputStream.nullOutputStream()
                );

                PrintStream err = new PrintStream(
                        OutputStream.nullOutputStream()
                )
        ) {
            // Act
            int exitCode = runner.run(
                    new String[]{"all"},
                    out,
                    err
                                     );

            // Assert
            assertEquals(0, exitCode);

            assertEquals(
                    List.of("test1", "test2", "test3"),
                    executionOrder
                        );
        }
    }

    @Test
    void shouldRejectInvalidScenarioRegistry() {

        assertThrows(
                IllegalArgumentException.class,
                () -> new ScenarioRunner(List.of())
                    );

        assertThrows(
                IllegalArgumentException.class,
                () -> new ScenarioRunner(
                        List.of(new TestScenario(""))
                )
                    );

        assertThrows(
                IllegalArgumentException.class,
                () -> new ScenarioRunner(
                        List.of(
                                new TestScenario("storage"),
                                new TestScenario("storage")
                               )
                )
                    );

        assertThrows(
                IllegalArgumentException.class,
                () -> new ScenarioRunner(
                        List.of(new TestScenario("all"))
                )
                    );

        assertThrows(
                IllegalArgumentException.class,
                () -> new ScenarioRunner(
                        List.of(new TestScenario("--help"))
                )
                    );

        assertThrows(
                IllegalArgumentException.class,
                () -> new ScenarioRunner(null)
                    );

        assertThrows(
                IllegalArgumentException.class,
                () -> new ScenarioRunner(
                        Collections.singletonList(null)
                )
                    );

        assertThrows(
                IllegalArgumentException.class,
                () -> new ScenarioRunner(
                        List.of(new TestScenario(null))
                )
                    );

        assertThrows(
                IllegalArgumentException.class,
                () -> new ScenarioRunner(
                        List.of(new TestScenario("   "))
                )
                    );
    }


    private static final class TestScenario implements DemoScenario {

        private final String id;
        private int executions;
        private final List<String> executionOrder;

        TestScenario(String id) {
            this.id = id;
            this.executionOrder = new ArrayList<>();
        }

        public TestScenario(String id, List<String> executionOrder) {
            this.id = id;
            this.executionOrder = executionOrder;
        }

        @Override
        public String id() {
            return id;
        }

        @Override
        public String title() {
            return id;
        }

        @Override
        public void run(PrintStream out) {
            executions++;
            executionOrder.add(id);
            out.println("Executed: " + id);
        }

        int executions() {
            return executions;
        }
    }
}

