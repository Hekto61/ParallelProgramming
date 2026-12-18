package PP.DZ;

import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Supplier;


interface Promise<T> {
    T get() throws InterruptedException;
    void complete(T value);
    Future<T> toFuture();
}

interface Future<T> {
    T await() throws InterruptedException;
    boolean isComplete();

    static <T> Future<T> apply(Supplier<T> eval, Executor executor) {
        SimplePromise<T> promise = new SimplePromise<>();
        executor.execute(() -> {
            try {
                T result = eval.get();
                promise.complete(result);
            } catch (Throwable t) {
                promise.completeExceptionally(t);
            }
        });
        return promise.toFuture();
    }
}

class SimplePromise<T> implements Promise<T> {
    private final Object lock = new Object();
    private T value;
    private Throwable error;
    private boolean completed = false;

    @Override
    public T get() throws InterruptedException {
        synchronized (lock) {
            while (!completed) {
                lock.wait();
            }
            if (error != null) {
                if (error instanceof RuntimeException) {
                    throw (RuntimeException) error;
                }
                if (error instanceof Error) {
                    throw (Error) error;
                }
                throw new RuntimeException(error);
            }
            return value;
        }
    }

    @Override
    public void complete(T value) {
        synchronized (lock) {
            if (completed) {
                throw new IllegalStateException("Promise уже завершён");
            }
            this.value = value;
            this.completed = true;
            lock.notifyAll();
        }
    }

    public void completeExceptionally(Throwable error) {
        synchronized (lock) {
            if (completed) {
                throw new IllegalStateException("Promise уже завершён");
            }
            this.error = error;
            this.completed = true;
            lock.notifyAll();
        }
    }

    private boolean isCompleted() {
        synchronized (lock) {
            return completed;
        }
    }

    @Override
    public Future<T> toFuture() {
        return new Future<T>() {
            @Override
            public T await() throws InterruptedException {
                return SimplePromise.this.get();
            }

            @Override
            public boolean isComplete() {
                return SimplePromise.this.isCompleted();
            }
        };
    }
}

public class DZ9 {
    public static void main(String[] args) throws InterruptedException {
        ExecutorService executor = Executors.newFixedThreadPool(2);

        Future<Integer> future = Future.apply(() -> {
            try {
                Thread.sleep(1000); // имитация долгой работы
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Задача прервана", e);
            }
            return 40 + 2;
        }, executor);

        System.out.println("Задача запущена, isComplete = " + future.isComplete());

        int result = future.await(); // блокируется до завершения задачи

        System.out.println("Результат: " + result);
        System.out.println("Теперь isComplete = " + future.isComplete());

        executor.shutdown();
    }
}

