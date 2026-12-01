package PP.DZ;

import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

// Хз зачем, но я оставлю коменты
public class DZ7 {
    static class MySemaphore {
        private final AtomicInteger permits; // Атомарное количество паркингов/пермитов
        private final Queue<Thread> waiters = new ConcurrentLinkedQueue<>(); // Очередь из потоков, что хотят занять p

        MySemaphore(int init) {
            permits = new AtomicInteger(init);
        }

        void accurate(int n) { //Забираем точное количество мест
            if (tryAcquire(n)) return; // Или сразу
            Thread me = Thread.currentThread();
            waiters.add(me);
            try {
                while (!tryAcquire(n)) LockSupport.park(this); // Или крутимся в цикле пока не получим своё
            } finally {
                waiters.remove(me);
            }
        }

        void release(int n) { // Просто освобождаем занятое
            permits.addAndGet(n);
            for (Thread t : waiters) LockSupport.unpark(t);
        }

        private boolean tryAcquire(int n) { // Функция для захвата CASом колво доступных паркингов, если нет, то увы
            int p;
            do {
                p = permits.get();
                if (p < n) return false;
            } while (!permits.compareAndSet(p, p - n));
            return true;
        }
    }
    public static void main(String[] args) throws InterruptedException {
        MySemaphore sem = new MySemaphore(2); // Пример с двумя p и 4мя потоками, один из которых kuplinovplay

        for (int i = 1; i <= 3; i++) {
            final int id = i;
            new Thread(() -> {
                System.out.println("T" + id + " wants accurate(1)");
                sem.accurate(1);
                System.out.println("T" + id + " takes p, working...");
                sleep(500);
                System.out.println("T" + id + " release(1)");
                sem.release(1);
            }, "T" + i).start();
        }

        Thread fat = new Thread(() -> {
            System.out.println("FAT wants accurate(2)");
            sem.accurate(2);
            System.out.println("FAT takes 2 p atomic");
            sleep(300);
            System.out.println("FAT release(2)");
            sem.release(2);
        }, "FAT");
        fat.start();
        fat.join();

        sleep(2000);
        System.out.println("done");
    }

    static void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

}
