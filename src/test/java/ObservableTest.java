import customrxjava.core.Observable;
import customrxjava.core.Observer;
import customrxjava.core.Schedulers;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;


import static org.junit.jupiter.api.Assertions.*;

class ObservableTest {
    private static final int TEST_TIMEOUT_SECONDS = 3;


    @Test
    void shouldEmitItemsAndComplete() {
        List<Integer> receivedItems = new ArrayList<>();
        AtomicBoolean isCompleted = new AtomicBoolean(false);

        Observable.<Integer>create(observer -> {
            observer.onNext(1);
            observer.onNext(2);
            observer.onComplete();
        }).subscribe(new Observer<Integer>() {
            @Override
            public void onNext(Integer item) {
                receivedItems.add(item);
            }

            @Override
            public void onError(Throwable t) {
                fail("Unexpected error");
            }

            @Override
            public void onComplete() {
                isCompleted.set(true);
            }
        });

        assertEquals(List.of(1, 2), receivedItems);
        assertTrue(isCompleted.get());
    }


    @Test
    void mapShouldTransformItems() {
        List<String> results = new ArrayList<>();

        Observable.<Integer>create(observer -> {
            observer.onNext(1);
            observer.onNext(2);
            observer.onComplete();
        }).map(x -> "Item-" + x).subscribe(new Observer<String>() {
            @Override
            public void onNext(String item) {
                results.add(item);
            }

            @Override
            public void onError(Throwable t) {
                fail("Unexpected error");
            }

            @Override
            public void onComplete() {
            }
        });

        assertEquals(List.of("Item-1", "Item-2"), results);
    }

    @Test
    void mapShouldPropagateErrors() {
        AtomicReference<Throwable> receivedError = new AtomicReference<>();

        Observable.<Integer>create(observer -> {
            observer.onNext(1);
            observer.onNext(2);
            observer.onComplete();
        }).map(x -> {
            if (x == 2) throw new RuntimeException("Test error");
            return x;
        }).subscribe(new Observer<Integer>() {
            @Override
            public void onNext(Integer item) {
            }

            @Override
            public void onError(Throwable t) {
                receivedError.set(t);
            }

            @Override
            public void onComplete() {
                fail("Should not complete after error");
            }
        });

        assertEquals("Test error", receivedError.get().getMessage());
    }


    @Test
    void filterShouldSkipItems() {
        List<Integer> results = new ArrayList<>();

        Observable.<Integer>create(observer -> {
            observer.onNext(1);
            observer.onNext(2);
            observer.onNext(3);
            observer.onComplete();
        }).filter(x -> x % 2 != 0).subscribe(new Observer<Integer>() {
            @Override
            public void onNext(Integer item) {
                results.add(item);
            }

            @Override
            public void onError(Throwable t) {
                fail("Unexpected error");
            }

            @Override
            public void onComplete() {
            }
        });

        assertEquals(List.of(1, 3), results);
    }


    @Test
    void subscribeOnShouldChangeThread() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Thread> executionThread = new AtomicReference<>();
        Thread testThread = Thread.currentThread();

        Observable.<Integer>create(observer -> {
            executionThread.set(Thread.currentThread());
            observer.onNext(1);
            observer.onComplete();
        }).subscribeOn(Schedulers.io()).subscribe(new Observer<Integer>() {
            @Override
            public void onNext(Integer item) {
            }

            @Override
            public void onError(Throwable t) {
                fail("Unexpected error");
            }

            @Override
            public void onComplete() {
                latch.countDown();
            }
        });

        assertTrue(latch.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertNotEquals(testThread, executionThread.get());
    }


    @Test
    void observeOnShouldChangeThread() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Thread> receiveThread = new AtomicReference<>();
        Thread testThread = Thread.currentThread();

        Observable.<Integer>create(observer -> {
            observer.onNext(1);
            observer.onComplete();
        }).observeOn(Schedulers.single()).subscribe(new Observer<Integer>() {
            @Override
            public void onNext(Integer item) {
                receiveThread.set(Thread.currentThread());
            }

            @Override
            public void onError(Throwable t) {
                fail("Unexpected error");
            }

            @Override
            public void onComplete() {
                latch.countDown();
            }
        });

        assertTrue(latch.await(TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertNotEquals(testThread, receiveThread.get());
    }


    @Test
    void shouldHandleSourceErrors() {
        AtomicReference<Throwable> receivedError = new AtomicReference<>();

        Observable.<Integer>create(observer -> observer.onError(new RuntimeException("Source error"))).subscribe(new Observer<Integer>() {
            @Override
            public void onNext(Integer item) {
                fail("Should not receive items");
            }

            @Override
            public void onError(Throwable t) {
                receivedError.set(t);
            }

            @Override
            public void onComplete() {
                fail("Should not complete");
            }
        });

        assertEquals("Source error", receivedError.get().getMessage());
    }
}