package PP.DZ;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

public class DZ8 {
    public class Barrier {
        private final AtomicInteger remaining;
        private final Queue<Thread> waiters = new ConcurrentLinkedQueue<>();

        public Barrier(int parties) {
            if (parties <= 0) throw new IllegalArgumentException();
            this.remaining = new AtomicInteger(parties);
        }

        public void await() {
            Thread me = Thread.currentThread();
            waiters.add(me);
            if (remaining.decrementAndGet() == 0) {
                for (Thread t : waiters) {
                    if (t != me) LockSupport.unpark(t);
                }
                return;
            }
            while (remaining.get() > 0) {
                LockSupport.park(this);
            }
        }
    }
}


