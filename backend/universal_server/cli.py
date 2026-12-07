from __future__ import annotations

import argparse
import json
import os
import signal
import sys
from pathlib import Path

from backend.common import read_secret

from .async_server import AsyncUniversalStateServer
from .benchmark import run_benchmark
from .server import UniversalStateServer
from .security import SecurityConfig
from backend.vector_server import VectorStateServerV2
from backend.replication import ReplicaStateServer
from backend.memory import MemoryVersioningEngine, PackedMindConsolidator
from backend.expert_pairs import ExpertPairPool, RequestPriority


def _build_security_config(api_keys_file: str | None) -> SecurityConfig | None:
    resolved = (
        api_keys_file
        or os.environ.get("AHANAFLOW_API_KEYS_FILE")
        or os.environ.get("AHANAFLOW_API_KEY_REGISTRY_PATH")
        or ""
    ).strip()
    sealed_policy_file = os.environ.get("AHANAFLOW_SEALED_POLICY_FILE", "").strip()
    sealed_policy_key = read_secret("AHANAFLOW_SEALED_POLICY_KEY")
    license_key = read_secret("AHANAFLOW_LICENSE_KEY")
    if not resolved and not sealed_policy_file and not license_key:
        return None
    return SecurityConfig(
        api_keys_file=resolved or None,
        sealed_policy_file=sealed_policy_file or None,
        sealed_policy_key=sealed_policy_key or None,
        license_key=license_key or None,
        require_auth=True,
    )


def main() -> int:
    parser = argparse.ArgumentParser(prog="ahana-universal", description="Ahana universal compressed state server")
    sub = parser.add_subparsers(dest="command", required=True)

    serve = sub.add_parser("serve", help="Start the universal state server")
    serve.add_argument("--wal", default="./universal_server.wal", help="WAL path")
    serve.add_argument("--host", default="127.0.0.1", help="Bind host")
    serve.add_argument("--port", type=int, default=9633, help="Bind port")
    serve.add_argument("--runtime", choices=["threaded", "async"], default="threaded", help="Server runtime")
    serve.add_argument("--wire-protocol", choices=["json", "resp"], default="json", help="Server wire protocol")
    serve.add_argument(
        "--durability-mode",
        choices=["safe", "fast", "strict"],
        default="safe",
        help="Durability mode for the universal WAL",
    )
    serve.add_argument("--fast-batch-size", type=int, default=None, help="Experimental fast-mode batch size override")
    serve.add_argument(
        "--fast-flush-interval-ms",
        type=float,
        default=None,
        help="Experimental fast-mode flush interval override in milliseconds",
    )
    serve.add_argument(
        "--no-compress-threshold",
        type=int,
        default=None,
        help="Experimental raw-frame threshold override before WAL compression",
    )
    serve.add_argument("--api-keys-file", default="", help="Structured registry or flat hash file for API key auth")

    serve_vector = sub.add_parser("serve-vector-v2", help="Start the separate vector-capable v2 server")
    serve_vector.add_argument("--wal", default="./vector_server_v2.wal", help="Vector WAL path")
    serve_vector.add_argument("--host", default="127.0.0.1", help="Bind host")
    serve_vector.add_argument("--port", type=int, default=9644, help="Bind port")
    serve_vector.add_argument("--api-keys-file", default="", help="Structured registry or flat hash file for API key auth")

    serve_replica = sub.add_parser("serve-replica", help="Start read-replica for state database (reduces contention)")
    serve_replica.add_argument("--primary-host", default="127.0.0.1", help="Primary state server host")
    serve_replica.add_argument("--primary-port", type=int, default=9633, help="Primary state server port")
    serve_replica.add_argument("--replica-host", default="127.0.0.1", help="Replica bind host")
    serve_replica.add_argument("--replica-port", type=int, default=9643, help="Replica bind port")
    serve_replica.add_argument("--wal", default="./replica_server.wal", help="Replica WAL path")
    serve_replica.add_argument("--sync-interval-ms", type=float, default=10.0, help="Sync interval in milliseconds")

    expert_pool = sub.add_parser("serve-expert-pool", help="Start expert pairs connection pool (prevents timeouts)")
    expert_pool.add_argument("--host", default="127.0.0.1", help="Bind host for pool API")
    expert_pool.add_argument("--port", type=int, default=19799, help="Pool API port")
    expert_pool.add_argument("--expert-host", default="127.0.0.1", help="Expert pairs service host")
    expert_pool.add_argument("--expert-port", type=int, default=19798, help="Expert pairs service port")
    expert_pool.add_argument("--num-workers", type=int, default=12, help="Number of worker threads")

    consolidate = sub.add_parser("consolidate-packed-mind", help="Sync packed mind with main vector DB (gap detection)")
    consolidate.add_argument("--packed-host", default="127.0.0.1", help="Packed mind host")
    consolidate.add_argument("--packed-port", type=int, default=17396, help="Packed mind port")
    consolidate.add_argument("--main-host", default="127.0.0.1", help="Main vector DB host")
    consolidate.add_argument("--main-port", type=int, default=19796, help="Main vector DB port")
    consolidate.add_argument("--interval-seconds", type=int, default=300, help="Consolidation interval")

    bench = sub.add_parser("benchmark", help="Run benchmark against local SQLite")
    bench.add_argument("--iterations", type=int, default=20_000, help="Benchmark iterations")

    args = parser.parse_args()

    if args.command == "serve":
        signal.signal(signal.SIGTERM, signal.default_int_handler)
        server_class = AsyncUniversalStateServer if args.runtime == "async" else UniversalStateServer
        server_kwargs = {
            "host": args.host,
            "port": args.port,
            "durability_mode": args.durability_mode,
            "fast_batch_size": args.fast_batch_size,
            "fast_flush_interval_ms": args.fast_flush_interval_ms,
            "no_compress_threshold": args.no_compress_threshold,
            "security_config": _build_security_config(args.api_keys_file),
        }
        if args.runtime == "async":
            server_kwargs["wire_protocol"] = args.wire_protocol
        server = server_class(Path(args.wal), **server_kwargs)
        host, port = server.address
        print(f"Universal server listening on {host}:{port} WAL={args.wal}")
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.shutdown()
        print("Server stopped")
        return 0

    if args.command == "serve-vector-v2":
        signal.signal(signal.SIGTERM, signal.default_int_handler)
        server = VectorStateServerV2(
            Path(args.wal),
            host=args.host,
            port=args.port,
            security_config=_build_security_config(args.api_keys_file),
        )
        host, port = server.address
        print(f"Vector v2 server listening on {host}:{port} WAL={args.wal}")
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.shutdown()
        print("Vector server stopped")
        return 0

    if args.command == "serve-replica":
        signal.signal(signal.SIGTERM, signal.default_int_handler)
        server = ReplicaStateServer(
            primary_host=args.primary_host,
            primary_port=args.primary_port,
            replica_host=args.replica_host,
            replica_port=args.replica_port,
            replica_wal_path=args.wal,
            sync_interval_ms=args.sync_interval_ms,
        )
        print(f"Replica server listening on {args.replica_host}:{args.replica_port}")
        print(f"Syncing from primary: {args.primary_host}:{args.primary_port}")
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.shutdown()
        print("Replica server stopped")
        return 0

    if args.command == "serve-expert-pool":
        signal.signal(signal.SIGTERM, signal.default_int_handler)
        pool = ExpertPairPool(
            num_workers=args.num_workers,
            expert_pairs_host=args.expert_host,
            expert_pairs_port=args.expert_port,
        )
        pool.start()
        print(f"Expert pairs pool started: {args.num_workers} workers")
        print(f"Routing to expert service: {args.expert_host}:{args.expert_port}")
        try:
            import time
            while True:
                time.sleep(1)
                metrics = pool.metrics()
                if metrics["total_requests"] > 0 and metrics["total_requests"] % 50 == 0:
                    print(f"Pool metrics: {metrics['total_completions']} completed, "
                          f"{metrics['total_timeouts']} timeouts, "
                          f"p95={metrics['latency_p95_ms']:.1f}ms")
        except KeyboardInterrupt:
            pass
        finally:
            pool.stop()
        print("Expert pairs pool stopped")
        return 0

    if args.command == "consolidate-packed-mind":
        consolidator = PackedMindConsolidator(
            packed_mind_host=args.packed_host,
            packed_mind_port=args.packed_port,
            main_vector_host=args.main_host,
            main_vector_port=args.main_port,
            consolidation_interval_seconds=args.interval_seconds,
        )
        print("Starting packed mind consolidation...")
        try:
            metrics = consolidator.run_consolidation()
            print(f"Consolidation complete:")
            print(f"  Total entries scanned: {metrics.total_scanned}")
            print(f"  Gaps detected: {metrics.gaps_detected}")
            print(f"  Items synced: {metrics.items_synced}")
            print(f"  Duration: {metrics.duration_ms:.0f}ms")
            return 0
        except Exception as e:
            print(f"Consolidation failed: {e}", file=sys.stderr)
            return 1

    if args.command == "benchmark":
        result = run_benchmark(iterations=args.iterations)
        print(json.dumps(result, indent=2))
        return 0

    return 1


if __name__ == "__main__":
    sys.exit(main())
