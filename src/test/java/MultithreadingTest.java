import customrxjava.core.Observable;
import customrxjava.core.Observer;
import customrxjava.core.Schedulers;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

public class MultithreadingTest {

    @Test
    void testSubscribeOnDifferentThread() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicInteger executionThread = new AtomicInteger();
        Thread mainThread = Thread.currentThread();


        Observable.<Integer>create(observer -> {
            executionThread.set(Thread.currentThread().hashCode());
            observer.onNext(1);
            observer.onComplete();
        }).subscribeOn(Schedulers.io()).subscribe(new Observer<Integer>() {
            @Override
            public void onNext(Integer item) {

            }

            @Override
            public void onError(Throwable t) {
                fail("Should not be called");
            }

            @Override
            public void onComplete() {
                latch.countDown();
            }
        });

        assertTrue(latch.await(1, TimeUnit.SECONDS));
        assertNotEquals(mainThread.hashCode(), executionThread.get());
    }

    @Test
    void testObserveOnDifferentThread() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicInteger receiveThread = new AtomicInteger();
        Thread mainThread = Thread.currentThread();


        Observable.<Integer>create(observer -> {
            observer.onNext(1);
            observer.onComplete();
        }).observeOn(Schedulers.single()).subscribe(new Observer<Integer>() {
            @Override
            public void onNext(Integer item) {
                receiveThread.set(Thread.currentThread().hashCode());
            }

            @Override
            public void onError(Throwable t) {
                fail("Should not be called");
            }

            @Override
            public void onComplete() {
                latch.countDown();
            }
        });

        assertTrue(latch.await(1, TimeUnit.SECONDS));
        assertNotEquals(mainThread.hashCode(), receiveThread.get());
    }

    @Test
    void testThreadSafetyWithMultipleItems() throws InterruptedException {
        int itemCount = 1000;
        CountDownLatch latch = new CountDownLatch(itemCount);
        AtomicInteger counter = new AtomicInteger();

        Observable.<Integer>create(observer -> {
            for (int i = 0; i < itemCount; i++) {
                observer.onNext(i);
            }
            observer.onComplete();
        }).subscribeOn(Schedulers.io()).observeOn(Schedulers.computation()).subscribe(new Observer<Integer>() {
            @Override
            public void onNext(Integer item) {
                counter.incrementAndGet();
                latch.countDown();
            }

            @Override
            public void onError(Throwable t) {
                fail("Should not be called");
            }

            @Override
            public void onComplete() {
            }
        });

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertEquals(itemCount, counter.get());
    }
}