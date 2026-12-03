# CMP3001 Process Synchronization Project: Bounded Print Queue

Yiğit Erel

Java simulation of a shared print service: P client threads produce print jobs into one
bounded FIFO queue of capacity K; C printer threads consume them. Synchronisation uses only
`java.util.concurrent.Semaphore`.

## Files

| File | Purpose |
|------|---------|
| `src/PrintJob.java` | Job with unique id (`C<client>-#<seq>`) and an ordinary/stop flag |
| `src/BoundedPrintQueue.java` | Circular-array queue guarded by three semaphores (`emptySlots`, `fullSlots`, `mutex`) |
| `src/PrintService.java` | Driver: starts clients and printers, sends stop jobs, verifies results |
| `src/QueueTests.java` | Unit tests (blocking, wakeup, null rejection, interrupt safety) plus repeated simulation runs |
| `REPORT.pdf`, `REPORT.docx` | Report (same content): design, correctness argument and test results |

## Build

Requires JDK 17 or newer.

```bash
javac -d out src/*.java
```

## Run the simulation

Default configuration (P=3, C=2, K=4, J=5, produce delay up to 50 ms, print delay up to 120 ms, fair semaphores):

```bash
java -cp out PrintService
```

Custom configuration:

```bash
java -cp out PrintService P C K J maxProduceMs maxPrintMs [fair] [quiet]
```

- `P`, `C`, `K`: positive integers (clients, printers, capacity)
- `J`: nonnegative integer (jobs per client)
- `maxProduceMs`, `maxPrintMs`: each delay is random in `[0, max]` ms
- `fair`: `true` (default) or `false` for semaphore fairness
- `quiet`: suppress per-job log lines, print only the checks

Example: `java -cp out PrintService 5 3 2 10 20 60 true`

The program prints a timestamped log, then the checks below, and exits with status 0 on PASS and 1 on FAIL:

- maximum observed queue size is at most K
- queue is empty at the end
- each ordinary job was inserted once, removed once and completed once
- removal order equals insertion order (FIFO)
- the C stop jobs were removed last

The default constants are at the top of `PrintService.java`.

## Run the tests

```bash
java -cp out QueueTests 20
```

The argument is the number of repetitions for each configuration (default 20). The suite runs 7
configurations, each with fair and unfair semaphores, and prints the total failure count.

## Shutdown

After all clients are joined, the driver puts one stop job per printer. FIFO order puts the stop
jobs behind every ordinary job. Each printer exits when it takes a stop job. Stop jobs are never printed.

## Package for submission

```bash
zip -r CMP3001_Project.zip src README.md REPORT.pdf REPORT.docx -x "*.DS_Store"
```

