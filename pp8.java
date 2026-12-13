import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

public class pp8 {
    private final int parties;
    private final AtomicInteger count;
    private final ConcurrentLinkedQueue<Thread> waiters = new ConcurrentLinkedQueue<>();
    private volatile boolean tripped = false;

    public pp8(int parties) {
        if (parties <= 0) throw new IllegalArgumentException("Parties must be positive");
        this.parties = parties;
        this.count = new AtomicInteger(parties);
    }

    public void await() throws InterruptedException {

        if (count.decrementAndGet() == 0) {
            tripped = true;

            Thread waiter;
            while ((waiter = waiters.poll()) != null) {
                LockSupport.unpark(waiter);
            }
            return;
        }

        boolean interrupted = false;
        Thread current = Thread.currentThread();
        waiters.add(current);

        if (tripped) {
            waiters.remove(current);
            if (interrupted) Thread.currentThread().interrupt();
            return;
        }

        while (!tripped) {
            LockSupport.park(this);
            if (Thread.interrupted()) {
                interrupted = true;
            }
        }

        waiters.remove(current);
        if (interrupted) Thread.currentThread().interrupt();
    }

    public int getParties() {
        return parties;
    }

    public int getNumberWaiting() {
        return parties - count.get();
    }
}