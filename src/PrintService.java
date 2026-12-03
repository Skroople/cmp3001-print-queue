// CMP3001 Process Synchronization Project - Yiğit Erel
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;

// Usage: java PrintService [P C K J maxProduceMs maxPrintMs [fair] [quiet]]
public class PrintService {
    // defaults when no arguments are given
    static final int DEFAULT_CLIENTS = 3;
    static final int DEFAULT_PRINTERS = 2;
    static final int DEFAULT_CAPACITY = 4;
    static final int DEFAULT_JOBS_PER_CLIENT = 5;
    static final int DEFAULT_MAX_PRODUCE_MS = 50;
    static final int DEFAULT_MAX_PRINT_MS = 120;

    final int clients, printers, capacity, jobsPerClient, maxProduceMs, maxPrintMs;
    final boolean fair, verbose;

    // only for measuring how many printers print at the same time
    private final Semaphore statMutex = new Semaphore(1);
    private int printingNow = 0;
    private int maxPrintingAtOnce = 0;

    private final long startNanos = System.nanoTime();

    PrintService(int clients, int printers, int capacity, int jobsPerClient,
                 int maxProduceMs, int maxPrintMs, boolean fair, boolean verbose) {
        if (clients <= 0 || printers <= 0 || capacity <= 0)
            throw new IllegalArgumentException("P, C and K must be positive");
        if (jobsPerClient < 0 || maxProduceMs < 0 || maxPrintMs < 0)
            throw new IllegalArgumentException("J and delays must be nonnegative");
        this.clients = clients;
        this.printers = printers;
        this.capacity = capacity;
        this.jobsPerClient = jobsPerClient;
        this.maxProduceMs = maxProduceMs;
        this.maxPrintMs = maxPrintMs;
        this.fair = fair;
        this.verbose = verbose;
    }

    public static void main(String[] args) throws InterruptedException {
        PrintService s;
        if (args.length == 0) {
            s = new PrintService(DEFAULT_CLIENTS, DEFAULT_PRINTERS, DEFAULT_CAPACITY,
                    DEFAULT_JOBS_PER_CLIENT, DEFAULT_MAX_PRODUCE_MS, DEFAULT_MAX_PRINT_MS, true, true);
        } else if (args.length >= 6) {
            boolean fair = args.length < 7 || Boolean.parseBoolean(args[6]);
            boolean quiet = args.length >= 8 && args[7].equals("quiet");
            s = new PrintService(Integer.parseInt(args[0]), Integer.parseInt(args[1]),
                    Integer.parseInt(args[2]), Integer.parseInt(args[3]),
                    Integer.parseInt(args[4]), Integer.parseInt(args[5]), fair, !quiet);
        } else {
            System.err.println("Usage: java PrintService [P C K J maxProduceMs maxPrintMs [fair] [quiet]]");
            System.exit(2);
            return;
        }
        System.exit(s.run() ? 0 : 1);
    }

    boolean run() throws InterruptedException {
        System.out.printf("Config: P=%d C=%d K=%d J=%d produce<=%dms print<=%dms fair=%b%n",
                clients, printers, capacity, jobsPerClient, maxProduceMs, maxPrintMs, fair);
        BoundedPrintQueue queue = new BoundedPrintQueue(capacity, fair);

        // each printer has its own list, merged after join()
        List<List<String>> completedByPrinter = new ArrayList<>();
        for (int i = 0; i < printers; i++) completedByPrinter.add(new ArrayList<>());

        Thread[] printerThreads = new Thread[printers];
        for (int i = 0; i < printers; i++) {
            final int pid = i + 1;
            final List<String> done = completedByPrinter.get(i);
            printerThreads[i] = new Thread(() -> printerLoop(pid, queue, done), "Printer-" + pid);
            printerThreads[i].start();
        }

        Thread[] clientThreads = new Thread[clients];
        for (int i = 0; i < clients; i++) {
            final int cid = i + 1;
            clientThreads[i] = new Thread(() -> clientLoop(cid, queue), "Client-" + cid);
            clientThreads[i].start();
        }

        for (Thread t : clientThreads) t.join();
        // stop jobs go in after every ordinary job, so FIFO makes them come out last
        for (int i = 1; i <= printers; i++) queue.put(PrintJob.stop(i));
        for (Thread t : printerThreads) t.join();

        return verify(queue, completedByPrinter);
    }

    private void clientLoop(int cid, BoundedPrintQueue queue) {
        try {
            for (int seq = 1; seq <= jobsPerClient; seq++) {
                sleepUpTo(maxProduceMs);
                PrintJob job = PrintJob.ordinary(cid, seq);
                log("Client-%d  submitting %s", cid, job);
                queue.put(job);
                log("Client-%d  queued     %s", cid, job);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void printerLoop(int pid, BoundedPrintQueue queue, List<String> done) {
        try {
            while (true) {
                PrintJob job = queue.take();
                if (job.isStop()) {
                    log("Printer-%d got %s, exiting", pid, job);
                    return;
                }
                log("Printer-%d printing   %s", pid, job);
                enterPrinting();
                sleepUpTo(maxPrintMs);
                leavePrinting();
                done.add(job.id());
                log("Printer-%d completed  %s", pid, job);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private boolean verify(BoundedPrintQueue q, List<List<String>> completedByPrinter) {
        int expected = clients * jobsPerClient;
        Set<String> expectedIds = new HashSet<>();
        for (int c = 1; c <= clients; c++)
            for (int s = 1; s <= jobsPerClient; s++) expectedIds.add(PrintJob.ordinary(c, s).id());

        List<String> completed = new ArrayList<>();
        for (List<String> l : completedByPrinter) completed.addAll(l);

        List<String> inserted = ordinaryOnly(q.insertLog());
        List<String> removed = ordinaryOnly(q.removeLog());

        boolean ok = true;
        ok &= check("capacity: max size " + q.maxObservedSize() + " <= K=" + capacity,
                q.maxObservedSize() <= capacity);
        ok &= check("queue empty at end (size=" + q.currentSize() + ")", q.currentSize() == 0);
        ok &= check("inserted once each: " + inserted.size() + "/" + expected,
                inserted.size() == expected && new HashSet<>(inserted).equals(expectedIds));
        ok &= check("removed once each: " + removed.size() + "/" + expected,
                removed.size() == expected && new HashSet<>(removed).equals(expectedIds));
        ok &= check("FIFO: removal order == insertion order", q.removeLog().equals(q.insertLog()));
        ok &= check("completed once each: " + completed.size() + "/" + expected,
                completed.size() == expected && new HashSet<>(completed).equals(expectedIds));
        ok &= check("stop jobs removed last, one per printer",
                q.removeLog().size() == expected + printers
                        && q.removeLog().subList(expected, expected + printers).stream().allMatch(id -> id.startsWith("STOP")));

        StringBuilder perPrinter = new StringBuilder();
        for (int i = 0; i < completedByPrinter.size(); i++)
            perPrinter.append(i == 0 ? "" : ", ").append("P").append(i + 1).append('=').append(completedByPrinter.get(i).size());
        System.out.println("  jobs per printer: " + perPrinter + "; max printers printing at once: " + maxPrintingAtOnce);
        System.out.println(ok ? "RESULT: PASS" : "RESULT: FAIL");
        return ok;
    }

    private static List<String> ordinaryOnly(List<String> ids) {
        List<String> out = new ArrayList<>();
        for (String id : ids) if (!id.startsWith("STOP")) out.add(id);
        return out;
    }

    private static boolean check(String what, boolean cond) {
        System.out.println("  [" + (cond ? "ok" : "FAILED") + "] " + what);
        return cond;
    }

    private void enterPrinting() throws InterruptedException {
        statMutex.acquire();
        printingNow++;
        if (printingNow > maxPrintingAtOnce) maxPrintingAtOnce = printingNow;
        statMutex.release();
    }

    private void leavePrinting() throws InterruptedException {
        statMutex.acquire();
        printingNow--;
        statMutex.release();
    }

    private static void sleepUpTo(int maxMs) throws InterruptedException {
        if (maxMs > 0) Thread.sleep(ThreadLocalRandom.current().nextInt(maxMs + 1));
    }

    private void log(String fmt, Object... args) {
        if (!verbose) return;
        long ms = (System.nanoTime() - startNanos) / 1_000_000;
        System.out.printf("%6d ms  %s%n", ms, String.format(fmt, args));
    }
}
