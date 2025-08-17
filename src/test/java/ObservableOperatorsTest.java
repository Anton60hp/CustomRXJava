import customrxjava.core.Observable;
import customrxjava.core.Observer;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;


import static org.junit.jupiter.api.Assertions.*;

public class ObservableOperatorsTest {

    @Test
    void testMapOperator() {
        Observable<Integer> observable = Observable.create(observer -> {
            observer.onNext(1);
            observer.onNext(2);
            observer.onComplete();
        });

        List<Integer> results = new ArrayList<>();
        observable.map(x -> x * 10).subscribe(new Observer<Integer>() {
            @Override
            public void onNext(Integer item) {
                results.add(item);
            }

            @Override
            public void onError(Throwable t) {
                fail("Should not be called");
            }

            @Override
            public void onComplete() {
                assertEquals(2, results.size());
            }
        });

        assertArrayEquals(new Integer[]{10, 20}, results.toArray());
    }

    @Test
    void testFilterOperator() {
        Observable<Integer> observable = Observable.create(observer -> {
            observer.onNext(1);
            observer.onNext(2);
            observer.onNext(3);
            observer.onComplete();
        });

        List<Integer> results = new ArrayList<>();
        observable.filter(x -> x % 2 != 0).subscribe(new Observer<Integer>() {
            @Override
            public void onNext(Integer item) {
                results.add(item);
            }

            @Override
            public void onError(Throwable t) {
                fail("Should not be called");
            }

            @Override
            public void onComplete() {
                assertEquals(2, results.size());
            }
        });

        assertArrayEquals(new Integer[]{1, 3}, results.toArray());
    }

    @Test
    void testFlatMapOperator() {

        Observable<Integer> source = Observable.<Integer>create(observer -> {
            observer.onNext(1);
            observer.onNext(2);
            observer.onComplete();
        });


        List<Integer> results = new ArrayList<>();


        Observable<Integer> transformed = source.flatMap(x -> Observable.<Integer>create(observer -> {
            observer.onNext(x * 10);
            observer.onNext(x * 20);
            observer.onComplete();
        }));


        transformed.subscribe(new Observer<Integer>() {
            @Override
            public void onNext(Integer item) {
                results.add(item);
            }

            @Override
            public void onError(Throwable t) {
                fail("Should not be called");
            }

            @Override
            public void onComplete() {
                assertEquals(4, results.size());
            }
        });


        assertArrayEquals(new Integer[]{10, 20, 20, 40}, results.toArray());
    }
}