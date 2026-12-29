package io.github.kusoroadeolu.xaddq;

import org.jetbrains.lincheck.Lincheck;
import org.jetbrains.lincheck.LincheckSettings;
import org.jetbrains.lincheck.datastructures.Operation;
import org.jetbrains.lincheck.scenario.ExecutionGenerator;
import org.jetbrains.lincheck.scenario.ExecutionScenario;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayDeque;
import java.util.Queue;

@ParameterizedClass
@ValueSource(strings = {"BasketQueue", "LPRQueue"})
public class LincheckQueueTests {

    public final String type;

    public LincheckQueueTests(String type) {
        this.type = type;
    }

    public static class BasketQueueLincheckTest {
        public ConcurrentQueue<Integer> q = new BasketFAAQueue<>();

        @Operation
        public boolean enqueue(int i) {
            return q.enqueue(i);
        }

        @Operation
        public Integer dequeue() {
            return q.dequeue();
        }
    }

    public static class LPRQueueLincheckTest {
        public ConcurrentQueue<Integer> q = new LPRQueue<>(Xadd.Kind.XADD);

        @Operation
        public boolean enqueue(int i) {
            return q.enqueue(i);
        }

        @Operation
        public Integer dequeue() {
            return q.dequeue();
        }
    }


    @Test
    public void sequentialityStressTest() {
        LincheckSettings settings = new LincheckSettings()
                .strategy(new LincheckSettings.TestingStrategy.Stress())
                .scenarioGeneration(new
                        LincheckSettings
                                .ScenarioGeneration()
                        .sequentialSpecification(SequentialQueue.class)
                        .threads(3)
                        .operationsPerThread(4)
                );
        Class<?> clazz;

        if ("basketqueue".equalsIgnoreCase(type))
            clazz = BasketQueueLincheckTest.class;
        else
            clazz = LPRQueueLincheckTest.class;

        Lincheck.runConcurrentTest(settings, clazz);
    }

    @Test
    public void stressTest() {
        Lincheck.runConcurrentTest(new LincheckSettings()
                .strategy(new LincheckSettings.TestingStrategy.Stress()), () -> {

            ConcurrentQueue<Integer> q = queueFromType(type);
            q.enqueue(1);
            q.enqueue(-1);
            q.enqueue(0);

            Thread t1 = new Thread(() -> {
                q.dequeue();
                q.dequeue();
                q.dequeue();
                q.dequeue();
            });

            Thread t2 = new Thread(() -> {
                q.enqueue(-1);
                q.dequeue();
                q.dequeue();
                q.dequeue();
            });

            Thread t3 = new Thread(() -> {
                q.dequeue();
                q.dequeue();
                q.enqueue(1);
                q.enqueue(-2);
            });

            Thread t4 = new Thread(() -> {
                q.dequeue();
                q.enqueue(2);
                q.dequeue();
                q.dequeue();
            });

            t1.start();
            t2.start();
            t3.start();
            t4.start();

            try {
                t1.join();
                t2.join();
                t3.join();
                t4.join();
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        });
    }



    ConcurrentQueue<Integer> queueFromType(String s) {
        return switch (s) {
            case "BasketQueue" -> new BasketFAAQueue<>();
            case "LPRQueue" -> new LPRQueue<>(Xadd.Kind.XADD);
            default -> throw new RuntimeException();
        };
    }


    public static class SequentialQueue {
        private Queue<Integer> q = new ArrayDeque<>();

        public boolean enqueue(int i) {
            return q.offer(i);
        }

        public Integer dequeue() {
            return q.poll();
        }
    }
}