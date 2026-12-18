# SOC 3010 Operating Systems — Term Project: Job Runner

**Team number:** 18

**Team member and team leader:** Malika Xayitmetova (U2410274)

The team has one member, so all five components are owned by the same person.

| Component | Owner |
|---|---|
| Protocol and client (`src/client.c`, `src/common.h`, messages in `src/server.c: serve_client`) | Malika Xayitmetova (U2410274) |
| Scheduler and policy (`src/server.c`: `policy_next`, `pick_worker`, `dispatcher`) | Malika Xayitmetova (U2410274) |
| Worker and limits (`src/worker.c`) | Malika Xayitmetova (U2410274) |
| Durability and recovery (`src/server.c`: `apply`, `record`, `replay_journal`, cancel, worker goodbye) | Malika Xayitmetova (U2410274) |
| Operations and report (`Makefile`, repository, `report.pdf`, `tests/check.sh`) | Malika Xayitmetova (U2410274) |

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
