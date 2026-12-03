// CMP3001 Process Synchronization Project - Yiğit Erel
public final class PrintJob {
    private final int clientId;
    private final int seq;
    private final boolean stop;

    private PrintJob(int clientId, int seq, boolean stop) {
        this.clientId = clientId;
        this.seq = seq;
        this.stop = stop;
    }

    public static PrintJob ordinary(int clientId, int seq) {
        return new PrintJob(clientId, seq, false);
    }

    public static PrintJob stop(int n) {
        return new PrintJob(-1, n, true);
    }

    public boolean isStop() { return stop; }
    public int clientId() { return clientId; }
    public int seq() { return seq; }

    public String id() {
        return stop ? "STOP-" + seq : "C" + clientId + "-#" + seq;
    }

    @Override
    public String toString() { return id(); }
}
