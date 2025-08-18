# CustomRXJava

## Описание структуры

### Observable - поток данных, который может:

испускать элементы (onNext)

сообщать об ошибках (onError)

сигнализировать о завершении (onComplete)

### Observer - подписчик, который:

получает элементы

обрабатывает ошибки

реагирует на завершение

### Операторы реализованы как методы класса Observable:

map - преобразует элементы

filter - фильтрует элементы

flatMap - преобразует и "разворачивает" вложенные Observable

subscribeOn - указывает поток для выполнения источника

observeOn - указывает поток для получения результатов

## Принципы работы Schedulers

В проекте Scheduler представляет собой абстракцию над пулами потоков с единственным методом execute(Runnable task)

### IO Scheduler (IOThreadScheduler)
Принцип работы: Динамически расширяемый пул потоков

Особенности:

Создает новые потоки по мере необходимости

Переиспользует свободные потоки

Подходит для неограниченного количества I/O задач

### Computation Scheduler (ComputationScheduler)
Принцип работы: Фиксированный пул по числу ядер CPU

Особенности:

Оптимален для CPU-интенсивных операций

Предотвращает перегрузку системы

Количество потоков = количеству ядер процессора

### Single Scheduler (SingleThreadScheduler)
Принцип работы: Один выделенный поток

Особенности:

Гарантирует последовательное выполнение

Подходит для задач, требующих строгого порядка


## Реализованы тесты

Тесты охватывают все основные операторы (map, filter, flatMap, subscribeOn, observeOn), включая:

Проверку трансформации данных (map)

Фильтрацию (filter)

Асинхронную работу (flatMap)

Многопоточность (subscribeOn/observeOn)

### Проверка ошибок
Есть тесты для:

Распространения ошибок из источника

Ошибок в операторах (например, исключение в map)

Также реализованы многопоточные тесты

## Пример использования 
### map + filter

```java
Observable.create(observer -> {
    observer.onNext(1);
    observer.onNext(2);
    observer.onNext(3);
    observer.onComplete();
})
.filter(x -> x % 2 != 0)  
.map(x -> x * 10)         
.subscribe(
    item -> System.out.println("Received: " + item),
    error -> System.err.println("Error: " + error),
    () -> System.out.println("Done!")
);
```

### Асинхронная обработка 

```java
Observable.create(observer -> {
    System.out.println("Source thread: " + Thread.currentThread().getName());
    observer.onNext("Hello");
    observer.onComplete();
})
.subscribeOn(Schedulers.io())          
.observeOn(Schedulers.computation())   
.subscribe(
    item -> System.out.println("Processing thread: " + Thread.currentThread().getName()),
    Throwable::printStackTrace
);
```

### Комбинация операторов (flatMap)

```java
Observable.create(observer -> {
    observer.onNext("apple");
    observer.onNext("banana");
    observer.onComplete();
})
.flatMap(fruit -> Observable.create(fruitObserver -> {
    fruitObserver.onNext(fruit.toUpperCase());
    fruitObserver.onNext(fruit.length());
    fruitObserver.onComplete();
}))
.subscribe(
    item -> System.out.println("Item: " + item),
    error -> System.err.println("Error: " + error)
);
```

### Обработка ошибок 
```java
Observable.create(observer -> {
    observer.onNext(10);
    observer.onError(new RuntimeException("Something went wrong"));
    observer.onNext(20);  // Не будет обработан
})
.map(x -> x / 0)         // Исключение в операторе
.subscribe(
    item -> System.out.println("Result: " + item),
    error -> System.err.println("Caught error: " + error.getMessage())
);
```
