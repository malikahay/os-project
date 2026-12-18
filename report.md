# Term Project Report — Team 18 — Job Runner

SOC 3010 Operating Systems, Fall 2026 · Malika Xayitmetova (U2410274)

## 1. Design in one diagram

```
   Machine A (server)  ip a: 192.168.1.23            Machine B (worker)  ip a: 192.168.1.40
 +-------------------------------------------+      +-----------------------------------+
 |  ./server 5000                            |      |  ./worker 192.168.1.23 5000 K     |
 |   main: accept() -> 1 thread / connection |      |   main thread: reads RUN / CANCEL |
 |   dispatcher thread (cond. variable)      | TCP  |   run_job(): fork -> setpgid ->   |
 |   job table + worker table  (1 mutex)     |<-----|     sh -c "<cmd>", out+err->pipe  |
 |   jobs.log  (journal, fsync per line)     | HELLO|   1 monitor thread per job:       |
 |   out/<id>  (output of each job)          | RUN  |     output, timeout, waitpid      |
 |   signal thread: SIGTERM -> exit          |RESULT|   signal thread: SIGTERM          |
 +-------------------------------------------+      +-----------------------------------+
        ^  TCP: one request, one answer
        |
   ./client 192.168.1.23 5000 submit|status|cancel|fetch ...   (any machine)
```

The worker connects to the server, so the server needs no list of workers.
The job table and the journal live only on the server; the output of a job is
sent back with its result and stored in `out/<id>` on the server.

## 2. The protocol

One line per message, ending in `\n`, read with a buffered reader in a loop.

| Message | Fields | Sender | Answer |
|---|---|---|---|
| `SUBMIT <timeout> <prio> <command>` | timeout ≥ 1 s, prio 0–9, command = rest of line | client | `OK <id>` |
| `STATUS <id>` | job id | client | `OK <id> <state>` or `NO 2 <id> UNKNOWN` |
| `CANCEL <id>` | job id | client | `OK <id> CANCELLED`, `NO 1 <id> ALREADY FINISHED`, `NO 2 <id> UNKNOWN` |
| `FETCH <id>` | job id | client | `DATA <len>` + len bytes, `NO 1 <id> NOT FINISHED`, `NO 2 <id> UNKNOWN` |
| `ERR <text>` | reason | server | malformed request; client exits 1 |
| `HELLO <K>` | slots | worker (first line) | — |
| `RUN <id> <timeout> <command>` | | server | later a `RESULT` |
| `CANCEL <id>` | | server | the worker kills the group, then `RESULT ... CANCELLED` |
| `RESULT <id> <len> <state>` + len bytes | final state, output | worker | — |

`NO <n>` carries the client's exit code. **How the answer to fetch ends:** with a
length prefix, `DATA <len>\n`, then exactly `len` bytes, so output without a
final newline or with any bytes at all arrives unchanged. `RESULT` uses the same
length prefix.

## 3. The policy and a trace that proves it

**Priority with aging** (default; `POLICY=fifo` or `POLICY=sjf` switch it).
The next job is the QUEUED job with the highest effective priority
`min(9, prio + seconds_waited / 10)`; ties go to the oldest job, so with all
priorities at 0 it is exactly FIFO, and a job that waits long enough reaches 9
and cannot starve.

Both traces are from one run with the server and a worker (K=1) on two
separate Ubuntu 24.04 machines (containers on one network, worker started
with the server's address).

Trace 1 — priority (worker K=1 busy with `sleep 4`; then prio 0, 0, 9 submitted):
```
server: job T18-2 accepted (timeout=10 prio=0): echo low
server: job T18-3 accepted (timeout=10 prio=0): echo low2
server: job T18-4 accepted (timeout=10 prio=9): echo high
server: job T18-1 finished on worker 1: DONE 0
server: dispatch T18-4 -> worker 1 [policy=priority prio=9 ... waited=4s score=9 queued=3 ...]: echo high
server: dispatch T18-2 -> worker 1 [policy=priority prio=0 ... waited=4s score=0 queued=2 ...]: echo low
server: dispatch T18-3 -> worker 1 [policy=priority prio=0 ... waited=4s score=0 queued=1 ...]: echo low2
```
Trace 2 — aging (prio 0 job waits 22 s, a prio 1 job arrives 20 s later):
```
server: dispatch T18-6 -> worker 1 [policy=priority prio=0 ... waited=22s score=2 queued=2 ...]: echo old-low
server: dispatch T18-7 -> worker 1 [policy=priority prio=1 ... waited=2s score=1 queued=1 ...]: echo new-mid
```
Without aging T18-7 (prio 1) would have gone first.

## 4. Part 2: the journal

**Line format** (`jobs.log`, one change per line):
```
SUBMIT T18-7 10 0 1797241406 sort big.txt     id, timeout, prio, submit time, command
STATE T18-7 RUNNING
STATE T18-7 DONE 0          (or KILLED TIMEOUT, KILLED SIGNAL 9, CANCELLED, QUEUED)
```
Every change goes through `record()`: `journal_append()` (write + fsync) first,
then `apply()` changes the table, then the server answers. For a finished job
the output file `out/<id>` is renamed into place before its `STATE` line.

**At restart, in order:** (1) `journal_open` — cuts a half-written last line;
(2) read every line with `journal_next` and `apply` it — apply never writes;
(3) every job still RUNNING gets `STATE <id> QUEUED` and will run again from the
start; (4) the next id is the largest seen + 1; (5) bind the port
(`SO_REUSEADDR`) and wait for workers.

**A command that must not run twice:** `echo 100 >> balance.txt` (or any
append / money transfer / `mail ...`). If the server dies while it is RUNNING,
it is re-run after the restart and the line is appended twice. Re-running is
only safe for idempotent commands like `sort big.txt > sorted.txt`.

## 5. One real failure

**What went wrong: the timeout "killed" a job that kept running.** In a
version of the worker without its own process group (no `setpgid`, and the
kill sent with `kill(pid, SIGKILL)` to the shell only), row 4 failed on Ubuntu
24.04. The server reported the job as killed, but the command was still alive:
```
$ ./client 127.0.0.1 5000 submit "sleep 100" 2
T18-1
$ ./client 127.0.0.1 5000 status T18-1          (4 s later)
T18-1 KILLED TIMEOUT
$ pgrep -xf "sleep 100"
1775
worker: running T18-1 (pid 1773, timeout 2 s): sleep 100
worker: T18-1 finished: KILLED TIMEOUT (0 bytes of output)
```
**How the cause was found.** The worker log says it killed pid 1773, but pgrep
found pid 1775. `ps` showed who 1775 is:
```
$ ps -o pid,ppid,pgid,stat,args -A
   1766       1       1 Sl   ./worker 127.0.0.1 5000 1
   1775       1       1 S    sleep 100
```
`sh -c "sleep 100"` is two processes: the shell (1773) forked `sleep` (1775).
The kill reached only the shell; `sleep` became an orphan (its parent is now
1, PPID column) and kept running. Its PGID is 1, the same group as the worker,
so there was no group that held just this job.

**What was changed.** The child calls `setpgid(0, 0)` before `exec`, and the
parent calls `setpgid(pid, pid)` too (whichever runs first wins, so there is no
race). The job now has its own process group whose id is the shell's pid, and
every kill (timeout, cancel, SIGTERM, leftovers) is `kill(-pid, SIGKILL)`, which
reaches the shell and everything it started. After the change row 4 passes and
`pgrep -xf "sleep 100"` finds nothing.

## 6. Who owns what

| Component | Owner |
|---|---|
| Protocol and client | Malika Xayitmetova (U2410274) |
| Scheduler and policy | Malika Xayitmetova (U2410274) |
| Worker and limits | Malika Xayitmetova (U2410274) |
| Durability and recovery | Malika Xayitmetova (U2410274) |
| Operations and report | Malika Xayitmetova (U2410274) |

Team leader: Malika Xayitmetova (U2410274), the only member of team 18; all
five components are owned by her, as in README.md.
