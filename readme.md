# MIT 6.5840 – Distributed Systems (Go)

Practical implementation of core distributed systems components in Go:

- Distributed MapReduce
- Raft consensus algorithm
- Fault-tolerant key/value storage
- Dynamically reconfigurable sharded key/value service

This repository follows the MIT 6.5840 Distributed Systems curriculum and incrementally builds a fully replicated, strongly consistent distributed system.

---

## Implementation Status

### ✅ Lab 1 – Distributed MapReduce
Fully implemented.

Features:
- RPC-based coordinator/worker architecture
- Task lifecycle management (Idle → InProgress → Done)
- 10-second timeout-based task re-issue
- Map → Reduce phase barrier
- Atomic intermediate/output commits (temp + rename)
- At-least-once execution model with idempotent completion

---

### ⏳ Lab 2 – Raft Consensus
Planned / In Progress.

Target features:
- Leader election
- Log replication
- Commitment rules
- Crash recovery
- Snapshotting and log compaction

---

### ⏳ Lab 3 – Fault-Tolerant KV Store
Planned.

Target features:
- Replicated state machine on top of Raft
- Exactly-once client semantics
- Linearizable reads and writes
- Snapshot integration

---

### ⏳ Lab 4 – Shard Controller
Planned.

Target features:
- Dynamic shard configuration
- Deterministic rebalancing
- Versioned configuration state
- Raft-backed configuration management

---

### ⏳ Lab 5 – Sharded KV Service
Planned.

Target features:
- Multi-replica-group architecture
- Shard migration protocol
- Dynamic reconfiguration
- Cross-group state transfer
- Strong consistency under reconfiguration

---

## Architecture Progression

The project evolves through the following stages:

1. Task scheduling with failure recovery (MapReduce)
2. Replicated log and consensus (Raft)
3. Replicated state machine (KV service)
4. Dynamic reconfiguration (Shard Controller)
5. Multi-group sharded system (Sharded KV)

Each stage increases system complexity while preserving deterministic state transitions and consistency guarantees.

---

## Key Concepts Implemented

- RPC-based distributed coordination
- Deterministic state machines
- Timeout-based failure detection
- Idempotent request handling
- Atomic file commit patterns
- Leader-based replication
- Majority quorum agreement
- Dynamic configuration management
- Shard migration strategies

---

## Project Structure

```

mr/              # MapReduce implementation
raft/            # Raft consensus algorithm
kvraft/          # Fault-tolerant KV store
shardctrler/     # Shard configuration manager
shardkv/         # Sharded KV service
mrapps/          # MapReduce application plugins
main/            # Entry points and test harness

````

---

## Running MapReduce (Lab 1)

### Build plugin

```bash
cd src/main
go build -buildmode=plugin ../mrapps/wc.go
````

### Start coordinator

```bash
go run mrcoordinator.go sock123 pg-*.txt
```

### Start workers

```bash
go run mrworker.go wc.so sock123
```

### Run tests

From `src/main`:

```bash
make mr
```

---

## Failure Model

The system is designed to tolerate:

* Worker crashes
* Leader failures (Raft stage)
* Network partitions (Raft stage)
* Duplicate RPC delivery
* Delayed messages

Consistency is preserved via deterministic state machine application and quorum agreement.

---

## Design Principles

* Deterministic state transitions
* Strict phase barriers
* Clear ownership of state
* Idempotent RPC handling
* Atomic persistence operations
* Concurrency safety via explicit locking

---

## References

* Dean & Ghemawat — MapReduce (2004)
* Ongaro & Ousterhout — Raft (2014)
* MIT 6.5840 Distributed Systems

