# SOC 3010 Operating Systems — Term Project: Job Runner

**Team number:** 18

**Team leader:** TODO Name Surname

| Component | Owner |
|---|---|
| Protocol and client (`src/client.c`, `src/common.h`, messages in `src/server.c: serve_client`) | TODO |
| Scheduler and policy (`src/server.c`: `policy_next`, `pick_worker`, `dispatcher`) | TODO |
| Worker and limits (`src/worker.c`) | TODO |
| Durability and recovery (`src/server.c`: `apply`, `record`, `replay_journal`, cancel, worker goodbye) | TODO |
| Operations and report (`Makefile`, repository, `report.pdf`, `tests/check.sh`) | TODO |

## Build

```
make            # builds ./server ./worker ./client (Ubuntu 22.04/24.04, build-essential only)
make clean
```

## Run

```
./server 5000                       # POLICY=fifo|sjf|priority (default priority)
./worker <server-ip> 5000 [K]       # K = jobs at once, default 1
./client <server-ip> 5000 submit "sort big.txt" 10 [priority 0-9]
./client <server-ip> 5000 status T18-1
./client <server-ip> 5000 cancel T18-1
./client <server-ip> 5000 fetch  T18-1
```

The server keeps its journal in `jobs.log` and job outputs in `out/`, in the
directory it is started from. Delete both to start from an empty table.

## Self-check (rows 1–13)

```
sudo apt install netcat-openbsd     # nc, used by row 8
tests/check.sh                      # PORT=5055 tests/check.sh for another port
```
