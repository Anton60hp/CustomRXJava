package customrxjava.core;

import customrxjava.schedulers.Scheduler;

import java.util.function.Function;
import java.util.function.Predicate;

public class Observable<T> {

    public interface OnSubscribe<T> {
        void subscribe(Observer<? super T> observer);
    }

    private final OnSubscribe<T> onSubscribe;

    private Observable(OnSubscribe<T> onSubscribe) {
        this.onSubscribe = onSubscribe;
    }

    public static <T> Observable<T> create(OnSubscribe<T> onSubscribe) {
        return new Observable<>(onSubscribe);
    }

    public void subscribe(Observer<? super T> observer) {
        onSubscribe.subscribe(observer);
    }

    public <R> Observable<R> map(Function<? super T, ? extends R> mapper) {
        return create(observer -> subscribe(new Observer<T>() {
            private boolean done = false;

            public void onNext(T t) {
                if (done) return;
                try {
                    observer.onNext(mapper.apply(t));
                } catch (Throwable e) {
                    done = true;
                    observer.onError(e);
                }
            }

            public void onError(Throwable t) {
                if (!done) {
                    done = true;
                    observer.onError(t);
                }
            }

            public void onComplete() {
                if (!done) {
                    observer.onComplete();
                }
            }
        }));
    }

    public Observable<T> filter(Predicate<? super T> predicate) {
        return create(observer -> subscribe(new Observer<T>() {
            public void onNext(T t) {
                try {
                    if (predicate.test(t)) {
                        observer.onNext(t);
                    }
                } catch (Throwable e) {
                    observer.onError(e);
                }
            }
            public void onError(Throwable t) {
                observer.onError(t);
            }
            public void onComplete() {
                observer.onComplete();
            }
        }));
    }

    public <R> Observable<R> flatMap(Function<? super T, Observable<? extends R>> mapper) {
        return create(observer -> Observable.this.subscribe(new Observer<T>() {
            @Override
            public void onNext(T t) {
                try {
                    Observable<? extends R> observable = mapper.apply(t);
                    observable.subscribe(new Observer<R>() {
                        @Override
                        public void onNext(R r) {
                            observer.onNext(r);
                        }

                        @Override
                        public void onError(Throwable t) {
                            observer.onError(t);
                        }

                        @Override
                        public void onComplete() {

                        }
                    });
                } catch (Throwable e) {
                    observer.onError(e);
                }
            }

            @Override
            public void onError(Throwable t) {
                observer.onError(t);
            }

            @Override
            public void onComplete() {
                observer.onComplete();
            }
        }));
    }

    public Observable<T> subscribeOn(Scheduler scheduler) {
        return create(observer -> scheduler.execute(() -> this.subscribe(observer)));
    }

    public Observable<T> observeOn(Scheduler scheduler) {
        return create(observer -> subscribe(new Observer<T>() {
            public void onNext(T t) {
                scheduler.execute(() -> observer.onNext(t));
            }
            public void onError(Throwable t) {
                scheduler.execute(() -> observer.onError(t));
            }
            public void onComplete() {
                scheduler.execute(observer::onComplete);
            }
        }));
    }
}