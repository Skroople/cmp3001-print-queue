// CMP3001 Process Synchronization Project - Yiğit Erel
public class QueueTests {
    private static int failures = 0;

    public static void main(String[] args) throws Exception {
        int reps = args.length > 0 ? Integer.parseInt(args[0]) : 20;

        unitTests();

        // {P, C, K, J, maxProduceMs, maxPrintMs}
        int[][] configs = {
                {3, 2, 4, 5, 5, 10},
                {1, 1, 1, 20, 0, 0},
                {8, 2, 1, 25, 0, 1},     // clients block on full queue
                {2, 8, 3, 25, 2, 0},     // printers block on empty queue
                {10, 10, 5, 50, 0, 0},
                {4, 3, 2, 0, 0, 0},
                {6, 4, 100, 30, 0, 2},
        };
        int runs = 0;
        for (boolean fair : new boolean[]{true, false}) {
            for (int[] c : configs) {
                for (int r = 0; r < reps; r++) {
                    runs++;
                    PrintService s = new PrintService(c[0], c[1], c[2], c[3], c[4], c[5], fair, false);
                    if (!s.run()) failures++;
                }
            }
        }
        System.out.println();
        System.out.println("Simulation runs: " + runs + ", failures (all tests): " + failures);
        System.exit(failures == 0 ? 0 : 1);
    }

    private static void unitTests() throws Exception {
        System.out.println("== Unit tests ==");

        BoundedPrintQueue q = new BoundedPrintQueue(2);
        try { q.put(null); report("put(null) rejected", false); }
        catch (NullPointerException e) { report("put(null) rejected", true); }

        try { new BoundedPrintQueue(0); report("capacity 0 rejected", false); }
        catch (IllegalArgumentException e) { report("capacity 0 rejected", true); }

        // take() on empty queue should block, then wake on put()
        BoundedPrintQueue empty = new BoundedPrintQueue(1);
        PrintJob[] got = new PrintJob[1];
        Thread taker = new Thread(() -> {
            try { got[0] = empty.take(); } catch (InterruptedException ignored) { }
        });
        taker.start();
        Thread.sleep(200);
        report("take() on empty queue blocks (state=" + taker.getState() + ")",
                taker.getState() == Thread.State.WAITING);
        empty.put(PrintJob.ordinary(1, 1));
        taker.join(1000);
        report("blocked take() wakes after put()", !taker.isAlive() && got[0] != null && got[0].id().equals("C1-#1"));

        // put() on full queue should block, then wake on take()
        BoundedPrintQueue full = new BoundedPrintQueue(1);
        full.put(PrintJob.ordinary(1, 1));
        Thread putter = new Thread(() -> {
            try { full.put(PrintJob.ordinary(1, 2)); } catch (InterruptedException ignored) { }
        });
        putter.start();
        Thread.sleep(200);
        report("put() on full queue blocks (state=" + putter.getState() + ")",
                putter.getState() == Thread.State.WAITING);
        PrintJob first = full.take();
        putter.join(1000);
        report("blocked put() wakes after take()", !putter.isAlive() && first.id().equals("C1-#1"));
        report("FIFO: next take() returns C1-#2", full.take().id().equals("C1-#2"));

        // interrupting a blocked put() must not lose a permit
        BoundedPrintQueue leak = new BoundedPrintQueue(1);
        leak.put(PrintJob.ordinary(9, 1));
        Thread victim = new Thread(() -> {
            try { leak.put(PrintJob.ordinary(9, 2)); } catch (InterruptedException ignored) { }
        });
        victim.start();
        Thread.sleep(100);
        victim.interrupt();
        victim.join(1000);
        leak.take();
        leak.put(PrintJob.ordinary(9, 3));
        report("interrupted put() leaves queue consistent (size=" + leak.currentSize() + ")",
                leak.currentSize() == 1 && leak.take().id().equals("C9-#3"));

        // interrupting a thread that waits for mutex must return its counting permit
        for (boolean isPut : new boolean[]{true, false}) {
            BoundedPrintQueue m = new BoundedPrintQueue(1);
            if (!isPut) m.put(PrintJob.ordinary(8, 1));
            Runnable op = () -> {
                try {
                    if (isPut) m.put(PrintJob.ordinary(8, 1)); else m.take();
                } catch (InterruptedException ignored) { }
            };
            m.mutex.acquire();
            Thread waiting = new Thread(op);
            waiting.start();
            Thread.sleep(100);
            waiting.interrupt();
            waiting.join(1000);
            boolean stopped = !waiting.isAlive();
            m.mutex.release();
            Thread retry = new Thread(op);
            retry.setDaemon(true);
            retry.start();
            retry.join(1000);
            report((isPut ? "put()" : "take()") + " interrupted at mutex returns its permit",
                    stopped && !retry.isAlive() && m.currentSize() == (isPut ? 1 : 0));
        }

        System.out.println("== Simulation runs ==");
    }

    private static void report(String what, boolean ok) {
        System.out.println("  [" + (ok ? "ok" : "FAILED") + "] " + what);
        if (!ok) failures++;
    }
}
