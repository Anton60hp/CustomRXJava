import customrxjava.core.Observable;
import customrxjava.core.Observer;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

public class ErrorHandlingTest {

    @Test
    void testErrorPropagation() {
        Observable<Integer> observable = Observable.create(observer -> {
            observer.onNext(1);
            observer.onError(new RuntimeException("Test error"));
        });

        AtomicInteger receivedItems = new AtomicInteger();
        Throwable[] capturedError = new Throwable[1];

        observable.subscribe(new Observer<Integer>() {
            @Override
            public void onNext(Integer item) {
                receivedItems.incrementAndGet();
            }

            @Override
            public void onError(Throwable t) {
                capturedError[0] = t;
            }

            @Override
            public void onComplete() {
                fail("Should not be called");
            }
        });

        assertEquals(1, receivedItems.get());
        assertEquals("Test error", capturedError[0].getMessage());
    }

    @Test
    void testMapOperatorWithError() {
        Observable<Integer> observable = Observable.create(observer -> {
            observer.onNext(1);
            observer.onNext(2);
            observer.onComplete();
        });

        Throwable[] capturedError = new Throwable[1];

        observable.map(x -> {
            if (x == 2) throw new RuntimeException("Map error");
            return x;
        }).subscribe(new Observer<Integer>() {
            @Override
            public void onNext(Integer item) {

            }

            @Override
            public void onError(Throwable t) {
                capturedError[0] = t;
            }

            @Override
            public void onComplete() {
                fail("Should not complete");
            }
        });

        assertEquals("Map error", capturedError[0].getMessage());
    }
}