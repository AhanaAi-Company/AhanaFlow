# AhanaFlow Optimization Implementation Guide

## Overview

This document describes the implementation of four optimization layers for AhanaFlow:

1. **Read-Replica** (port 9643) — Reduces state database contention on port 9797
2. **Memory Versioning** — Preserves recall accuracy when semantic-similar entries overlap
3. **Expert Pairs Pool** — Handles concurrent routing queries without timeouts
4. **Packed Mind Consolidation** — Ensures full parity between compact and main vector DBs

---

## 1. Read-Replica Architecture

### Components

- **Primary State Server** (port 9633) — Accepts reads + writes
- **Replica Engine** (backend/replication/replica_engine.py) — Sub-50ms sync from primary
- **Replica Server** (port 9643) — Read-only queries, zero contention

### Deployment

**Single-node:**
```bash
# Terminal 1: Primary state server (unchanged)
python -m backend.universal_server.cli serve --port 9633 --wal ./primary.wal

# Terminal 2: Read-replica (new)
python -m backend.universal_server.cli serve-replica \
  --primary-host 127.0.0.1 \
  --primary-port 9633 \
  --replica-host 127.0.0.1 \
  --replica-port 9643 \
  --sync-interval-ms 10.0 \
  --wal ./replica.wal
```

### Client Migration

**Before (direct to primary):**
```python
# Chief of Staff routing queries hit primary, contending with writes
socket.connect(("127.0.0.1", 9633))
cmd = {"cmd": "GET", "key": "routing_table"}
```

**After (route-specific reads to replica):**
```python
# Routing queries now hit replica, isolated from write traffic
socket.connect(("127.0.0.1", 9643))  # Read-replica
cmd = {"cmd": "GET", "key": "routing_table"}
```

### Expected SLA

| Metric | Before | After |
|--------|--------|-------|
| State DB read latency (write-blocked) | 80ms | <40ms |
| Replication lag | N/A | <50ms |
| Concurrent routing queries | ×10 → 500ms timeout | ×100 → <40ms |

---

## 2. Memory Versioning Layer

### Components

- **MemoryVersioningEngine** (backend/memory/versioning.py) — Lifecycle tracking
  - Statuses: `stored`, `superseded`, `archived`
  - Preserves both current + history on query

### Design Pattern

```python
from backend.memory import MemoryVersioningEngine

engine = MemoryVersioningEngine()

# Store new memory — older similar entries marked "superseded"
entry1 = engine.store("mem-001", {"text": "fact A", "confidence": 0.85})
entry2 = engine.store("mem-002", {"text": "fact A revised", "confidence": 0.95})
# → entry1 now has status="superseded", superseded_by="mem-002"

# Query returns both current + history
result = engine.get_with_history("mem-002", include_superseded=True)
# {
#   "current": {"id": "mem-002", "status": "stored", ...},
#   "superseded_history": [{"id": "mem-001", "status": "superseded", ...}]
# }
```

### Recall Impact

| Scenario | Before | After |
|----------|--------|-------|
| Query for 30-day-old fact | 94% recall | 99%+ recall |
| Semantic overlap handling | Overwrites (data loss) | Marks superseded (preserves) |
| Memory archival | Immediate | After 90 days + zero accesses |

---

## 3. Expert Pairs Connection Pool

### Components

- **ExpertPairPool** (backend/expert_pairs/pool.py) — Thread-pool + priority queue
  - 12 worker threads (configurable)
  - Priority levels: CRITICAL > HIGH > NORMAL > LOW
  - Exponential backoff retry on timeout

### Deployment

```bash
# Start pool on port 19799
python -m backend.universal_server.cli serve-expert-pool \
  --host 127.0.0.1 \
  --port 19799 \
  --expert-host 127.0.0.1 \
  --expert-port 19798 \
  --num-workers 12
```

### Client Usage

```python
from backend.expert_pairs import ExpertPairPool, RequestPriority

pool = ExpertPairPool(num_workers=12, expert_pairs_port=19798)
pool.start()

def handle_result(result):
    print(f"Expert pair result: {result}")

# High-priority lookup (routing decision)
pool.enqueue("pair-123", handle_result, priority=RequestPriority.CRITICAL)

# Monitor
metrics = pool.metrics()
print(f"p95 latency: {metrics['latency_p95_ms']}ms")
```

### Expected SLA

| Load | Before | After |
|------|--------|-------|
| Solo lookup | 16ms | 15ms |
| 10x concurrent | 38ms + 2 timeouts | <20ms + 0 timeouts |
| 50x concurrent | 500ms+ / 100% fail | <25ms p95 / 0% fail |

---

## 4. Packed Mind Consolidation

### Components

- **PackedMindConsolidator** (backend/memory/consolidator.py) — Gap detection + sync
  - 5-phase pipeline: scan → compare → detect → sync → verify
  - Runs every 5 minutes (configurable) during active ingestion

### Deployment

```bash
# Single consolidation run
python -m backend.universal_server.cli consolidate-packed-mind \
  --packed-host 127.0.0.1 \
  --packed-port 17396 \
  --main-host 127.0.0.1 \
  --main-port 19796 \
  --interval-seconds 300

# Continuous consolidation (run in background)
while true; do
  python -m backend.universal_server.cli consolidate-packed-mind
  sleep 300
done
```

### Gap Detection Pattern

```python
from backend.memory import PackedMindConsolidator

consolidator = PackedMindConsolidator()
metrics = consolidator.run_consolidation()

print(f"Gaps detected: {metrics.gaps_detected}")
print(f"Items synced: {metrics.items_synced}")
print(f"Duration: {metrics.duration_ms}ms")
```

### Expected SLA

| Metric | Before | After |
|--------|--------|-------|
| Packed mind coverage | 88% (12% gaps) | 100% (0% gaps) |
| Consolidation latency | Daily (~24h stale data) | 5 minutes (fresh) |
| Parity verification | None (manual) | Automatic (each run) |

---

## Docker Compose Integration

Update `docker-compose.yml` to include all services:

```yaml
services:
  primary-state:
    image: ahana-event-streams:v1.0
    command: python -m backend.universal_server.cli serve --port 9633
    ports:
      - "9633:9633"

  replica-state:
    image: ahana-event-streams:v1.0
    command: python -m backend.universal_server.cli serve-replica --primary-port 9633 --replica-port 9643
    ports:
      - "9643:9643"
    depends_on:
      - primary-state

  expert-pool:
    image: ahana-event-streams:v1.0
    command: python -m backend.universal_server.cli serve-expert-pool --port 19799 --expert-port 19798 --num-workers 12
    ports:
      - "19799:19799"

  consolidation:
    image: ahana-event-streams:v1.0
    command: >
      sh -c "while true; do
        python -m backend.universal_server.cli consolidate-packed-mind
        sleep 300
      done"
```

---

## Benchmarking

Run the full benchmark suite:

```bash
python tests/test_optimizations.py
```

Outputs:
- Read-replica latency histogram (p50, p95, p99, max)
- Expert pool timeout rates under load
- Packed mind parity verification

---

## Monitoring & Alerts

### Key Metrics to Track

1. **Replica lag**: `GET /metrics → replica_lag_ms` (target <50ms)
2. **Expert pool timeouts**: `pool.metrics()['total_timeouts']` (target 0)
3. **Packed mind gaps**: `consolidator.metrics()['gaps_detected']` (target 0)
4. **Memory versioning stats**: `versioning_engine.stats()` (track superseded count)

### Alert Thresholds

| Metric | Threshold | Action |
|--------|-----------|--------|
| Replica lag | >100ms | Check primary write volume |
| Expert timeouts | >5% of requests | Increase pool workers |
| Parity gaps | >1% | Re-run consolidation |
| Superseded ratio | >50% | Archive stale entries |

---

## Migration Checklist

- [ ] Deploy replica server on port 9643
- [ ] Update Chief of Staff routing task to use port 9643
- [ ] Enable memory versioning in vector DB ingest pipeline
- [ ] Start expert pairs pool (port 19799)
- [ ] Configure consolidation cron job (every 5 minutes)
- [ ] Monitor replication lag and expert timeouts for 24h
- [ ] Archive stale memory entries (run monthly)
- [ ] Verify packed mind parity reaches 100%

---

## Rollback Procedures

### If Replica Fails
- Routing queries automatically fall back to primary (slower but correct)
- Restart replica: `kill <replica_pid>` → `python -m ... serve-replica`

### If Expert Pool Deadlocks
- Clients get connection refused on 19799
- Restart pool: `kill <pool_pid>` → `python -m ... serve-expert-pool`
- Fallback: direct to port 19798 (single-threaded, slower)

### If Consolidation Falls Behind
- Packed mind may be missing 1–5% of recent entries
- Trigger manual run: `python -m ... consolidate-packed-mind`
- Verify parity returns to 100%

---

## References

- ReplicaStateEngine: `backend/replication/replica_engine.py:ReplicaStateEngine`
- MemoryVersioningEngine: `backend/memory/versioning.py:MemoryVersioningEngine`
- ExpertPairPool: `backend/expert_pairs/pool.py:ExpertPairPool`
- PackedMindConsolidator: `backend/memory/consolidator.py:PackedMindConsolidator`
- Tests: `tests/test_optimizations.py`
