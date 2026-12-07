#!/bin/bash
# AhanaFlow Optimization Quick-Start Deployment
# Deploys all 4 optimization components in sequence

set -e

echo "================================"
echo "AhanaFlow Optimization Deploy"
echo "================================"
echo ""

BASE_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
cd "$BASE_DIR"

# Configuration
PRIMARY_HOST=${PRIMARY_HOST:-127.0.0.1}
PRIMARY_PORT=${PRIMARY_PORT:-9633}
REPLICA_PORT=${REPLICA_PORT:-9643}
EXPERT_POOL_PORT=${EXPERT_POOL_PORT:-19799}
EXPERT_HOST=${EXPERT_HOST:-127.0.0.1}
EXPERT_PORT=${EXPERT_PORT:-19798}
PACKED_HOST=${PACKED_HOST:-127.0.0.1}
PACKED_PORT=${PACKED_PORT:-17396}
MAIN_HOST=${MAIN_HOST:-127.0.0.1}
MAIN_PORT=${MAIN_PORT:-19796}

echo "[1] Starting Read-Replica (port $REPLICA_PORT)"
echo "    → Syncing from primary $PRIMARY_HOST:$PRIMARY_PORT"
python3 -m backend.universal_server.cli serve-replica \
  --primary-host "$PRIMARY_HOST" \
  --primary-port "$PRIMARY_PORT" \
  --replica-host 0.0.0.0 \
  --replica-port "$REPLICA_PORT" \
  --sync-interval-ms 10.0 \
  --wal ./data/replica_server.wal &
REPLICA_PID=$!
echo "    ✓ Replica started (PID $REPLICA_PID)"
sleep 2

echo ""
echo "[2] Starting Expert Pairs Pool (port $EXPERT_POOL_PORT)"
echo "    → Routing to expert service $EXPERT_HOST:$EXPERT_PORT"
python3 -m backend.universal_server.cli serve-expert-pool \
  --host 0.0.0.0 \
  --port "$EXPERT_POOL_PORT" \
  --expert-host "$EXPERT_HOST" \
  --expert-port "$EXPERT_PORT" \
  --num-workers 12 &
POOL_PID=$!
echo "    ✓ Pool started (PID $POOL_PID)"
sleep 2

echo ""
echo "[3] Starting Packed Mind Consolidation"
echo "    → Syncing packed mind $PACKED_HOST:$PACKED_PORT"
echo "    → Against main vector DB $MAIN_HOST:$MAIN_PORT"
python3 -m backend.universal_server.cli consolidate-packed-mind \
  --packed-host "$PACKED_HOST" \
  --packed-port "$PACKED_PORT" \
  --main-host "$MAIN_HOST" \
  --main-port "$MAIN_PORT" \
  --interval-seconds 300 &
CONSOLIDATE_PID=$!
echo "    ✓ Consolidation job scheduled (PID $CONSOLIDATE_PID)"
sleep 2

echo ""
echo "================================"
echo "✅ All optimization services started"
echo "================================"
echo ""
echo "Service Summary:"
echo "  • Read-Replica:         http://$PRIMARY_HOST:$REPLICA_PORT  (PID $REPLICA_PID)"
echo "  • Expert Pairs Pool:    http://$PRIMARY_HOST:$EXPERT_POOL_PORT  (PID $POOL_PID)"
echo "  • Consolidation Job:    Running (PID $CONSOLIDATE_PID)"
echo ""
echo "To stop all services:"
echo "  kill $REPLICA_PID $POOL_PID $CONSOLIDATE_PID"
echo ""
echo "To run benchmarks:"
echo "  python3 tests/test_optimizations.py"
echo ""
echo "To view logs:"
echo "  - Replica lag: Check replica metrics via GET /metrics → replica_lag_ms"
echo "  - Pool status: pool.metrics() in expert-pairs-pool logs"
echo "  - Consolidation: Check consolidation job logs"
echo ""

# Keep script running
wait
