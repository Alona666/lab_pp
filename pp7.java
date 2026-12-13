import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

public class pp7 {
    private final AtomicInteger permits;
    private final ConcurrentLinkedQueue<Thread> waiters = new ConcurrentLinkedQueue<>();

    public pp7(int permits) {
        if (permits < 0) throw new IllegalArgumentException("Permits cannot be negative");
        this.permits = new AtomicInteger(permits);
    }

    public void acquire() throws InterruptedException {
        boolean interrupted = false;
        while (true) {

            int current = permits.get();
            if (current > 0 && permits.compareAndSet(current, current - 1)) {

                waiters.remove(Thread.currentThread());
                if (interrupted) Thread.currentThread().interrupt();
                return;
            }

            Thread currentThread = Thread.currentThread();
            waiters.add(currentThread);

            int recheck = permits.get();
            if (recheck > 0 && permits.compareAndSet(recheck, recheck - 1)) {
                waiters.remove(currentThread);
                if (interrupted) Thread.currentThread().interrupt();
                return;
            }

            LockSupport.park(this);
            if (Thread.interrupted()) {
                interrupted = true;
            }
        }
    }

    public void release() {
        permits.incrementAndGet();
        Thread waiter = waiters.peek();
        if (waiter != null) {
            LockSupport.unpark(waiter);
        }
    }

    public int availablePermits() {
        return permits.get();
    }
}