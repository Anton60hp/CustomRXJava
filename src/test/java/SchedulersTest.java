import customrxjava.core.Schedulers;
import customrxjava.schedulers.Scheduler;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

public class SchedulersTest {

    @Test
    void testIoScheduler() throws InterruptedException {
        testScheduler(Schedulers.io());
    }

    @Test
    void testComputationScheduler() throws InterruptedException {
        testScheduler(Schedulers.computation());
    }

    @Test
    void testSingleThreadScheduler() throws InterruptedException {
        testScheduler(Schedulers.single());
    }

    private void testScheduler(Scheduler scheduler) throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicInteger executionCount = new AtomicInteger();

        scheduler.execute(() -> {
            executionCount.incrementAndGet();
            latch.countDown();
        });

        assertTrue(latch.await(1, TimeUnit.SECONDS));
        assertEquals(1, executionCount.get());
    }
}