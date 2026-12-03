// CMP3001 Process Synchronization Project - Yiğit Erel
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Semaphore;

// emptySlots = K (free slots), fullSlots = 0 (stored jobs), mutex = 1 (guards all fields below).
// Counting semaphore is always acquired before mutex, so nobody waits while holding mutex.
public class BoundedPrintQueue {
    private final PrintJob[] buffer;
    private int head = 0;
    private int tail = 0;
    private int size = 0;
    private int maxSize = 0;
    private final List<String> insertLog = new ArrayList<>();
    private final List<String> removeLog = new ArrayList<>();

    private final Semaphore emptySlots;
    private final Semaphore fullSlots;
    final Semaphore mutex; // package-private so QueueTests can hold it

    public BoundedPrintQueue(int capacity) {
        this(capacity, true);
    }

    public BoundedPrintQueue(int capacity, boolean fair) {
        if (capacity <= 0) throw new IllegalArgumentException("capacity must be positive: " + capacity);
        buffer = new PrintJob[capacity];
        emptySlots = new Semaphore(capacity, fair);
        fullSlots = new Semaphore(0, fair);
        mutex = new Semaphore(1, fair);
    }

    public void put(PrintJob job) throws InterruptedException {
        if (job == null) throw new NullPointerException("job must not be null");
        emptySlots.acquire();
        try {
            mutex.acquire();
        } catch (InterruptedException e) {
            emptySlots.release();        // undo the reservation
            throw e;
        }
        try {
            buffer[tail] = job;
            tail = (tail + 1) % buffer.length;
            size++;
            if (size > buffer.length) throw new IllegalStateException("size exceeded capacity: " + size);
            if (size > maxSize) maxSize = size;
            insertLog.add(job.id());
        } finally {
            mutex.release();
        }
        fullSlots.release();
    }

    public PrintJob take() throws InterruptedException {
        fullSlots.acquire();
        try {
            mutex.acquire();
        } catch (InterruptedException e) {
            fullSlots.release();         // undo the reservation
            throw e;
        }
        PrintJob job;
        try {
            job = buffer[head];
            buffer[head] = null;
            head = (head + 1) % buffer.length;
            size--;
            if (size < 0 || job == null) throw new IllegalStateException("took from empty queue");
            removeLog.add(job.id());
        } finally {
            mutex.release();
        }
        emptySlots.release();
        return job;
    }

    public int capacity() { return buffer.length; }

    // only read these after all threads are joined
    int maxObservedSize() { return maxSize; }
    int currentSize() { return size; }
    List<String> insertLog() { return insertLog; }
    List<String> removeLog() { return removeLog; }
}
