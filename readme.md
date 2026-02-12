
# Distributed MapReduce (MIT 6.5840 Lab 1)

Distributed MapReduce framework in Go with an RPC-based coordinator, parallel workers, timeout-based task re-issuance, and atomic intermediate/output commits. The Map/Reduce application code is loaded dynamically via Go plugins.

## Repository layout (Lab 1 scope)

- `src/mr/`
  - `coordinator.go` — task scheduling, phase barrier (Map → Reduce), timeout re-issue, RPC handlers
  - `worker.go` — worker loop, Map/Reduce execution, file I/O
  - `rpc.go` — RPC request/response types
- `src/mrapps/` — MapReduce applications (provided by course, loaded as plugins)
  - `wc.go`, `indexer.go`, `crash.go`, etc.
- `src/main/` — entrypoints (provided by course)
  - `mrcoordinator.go`, `mrworker.go`, `mrsequential.go`

## What this implements

### Coordinator responsibilities
- Maintains task state for **Map** and **Reduce** tasks:
  - `Idle → InProgress → Done`
- Enforces phase barrier:
  - **No Reduce tasks are issued until all Map tasks are Done**
- Failure recovery:
  - If a task is `InProgress` for more than **10 seconds**, it can be re-issued
- Idempotent completion:
  - Duplicate completion reports are ignored

### Worker responsibilities
Workers run in a loop:
1. `RequestTask` (RPC)
2. Execute task (Map or Reduce)
3. `ReportTask` (RPC)
4. Repeat until `Exit`

Workers do not keep global state: all scheduling decisions come from the coordinator.

## Execution semantics

- **At-least-once execution**:
  - A task may run more than once (e.g., if a worker crashes or stalls).
- **Exactly-once effects (filesystem)** are achieved via atomic commits:
  - write to temp file → `os.Rename()` to final name

## Files and formats

### Intermediate files (Map output)
Each Map task `mapId` produces `NReduce` files:

- `mr-<mapId>-<reduceId>`

Each file contains a stream of JSON-encoded `KeyValue` records (written via `json.Encoder.Encode`).

### Final output files (Reduce output)
Each Reduce task `reduceId` produces:

- `mr-out-<reduceId>`

Output format is strict (used by tests):

- one line per reduced key
- `fmt.Fprintf(file, "%v %v\n", key, value)`

## How to run

### Prerequisites
- Go installed (use the version recommended by the course repo).
- Run commands from the `6.5840/src` directory structure.

### Run tests (recommended)
From `src/main`:

```bash
make mr
````

This builds needed plugins and runs the grading tests from `mr/mr_test.go`.

### Manual run (word count)

#### 1) Build the application plugin

```bash
cd src/main
go build -buildmode=plugin ../mrapps/wc.go
```

#### 2) Start the coordinator (terminal 1)

```bash
cd src/main
rm -f mr-out*
go run mrcoordinator.go sock123 pg-*.txt
```

* `sock123` is the UNIX socket used for RPC.
* Each `pg-*.txt` is one Map input split.

#### 3) Start one or more workers (terminal 2..N)

```bash
cd src/main
go run mrworker.go wc.so sock123
```

Start multiple workers to get parallel execution.

#### 4) Inspect output

```bash
cat mr-out-* | sort | less
```

### Manual run (indexer)

```bash
cd src/main
go build -buildmode=plugin ../mrapps/indexer.go
rm -f mr-out*
go run mrcoordinator.go sock123 pg-*.txt
go run mrworker.go indexer.so sock123
```

### Crash recovery test app (manual)

The `crash` app randomly exits inside Map/Reduce to exercise re-issue logic:

```bash
cd src/main
go build -buildmode=plugin ../mrapps/crash.go
rm -f mr-out*
go run mrcoordinator.go sock123 pg-*.txt
go run mrworker.go crash.so sock123
```

## Expected behavior / gotchas

* Workers poll; when no work is immediately available they receive `Wait` and sleep briefly.
* Some RPC errors after coordinator exit (e.g., `connection refused`) are expected if workers race shutdown.
* Intermediate files must be written in the current working directory used by the tests.
* Always use temp+rename for:

    * `mr-<mapId>-<reduceId>`
    * `mr-out-<reduceId>`
      Otherwise crash-related tests can observe partial writes.


## Implementation notes (design choices)

* **Timeout-based re-issue** is checked lazily when workers call `RequestTask`.
* **Idempotent completion** prevents double-counting when a task is executed more than once.
* **Atomic commit** avoids partially written files being visible to Reduce tasks.