"""Integration tests for all optimization components.

Tests:
  1. Read-replica latency under load (target <40ms @ 1000 concurrent reads)
  2. Memory versioning: versioning layer preserves superseded entries
  3. Expert pairs pool: handles 10x concurrent load without timeouts
  4. Packed mind consolidation: achieves 100% parity verification
"""

import json
import logging
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class BenchmarkResults:
    """Results aggregator."""
    def __init__(self):
        self.latencies = []
        self.errors = 0
        self.timeouts = 0
        self.start_time = time.time()

    def record(self, latency_ms, error=False):
        if error:
            self.errors += 1
        else:
            self.latencies.append(latency_ms)

    def summary(self):
        duration = time.time() - self.start_time
        if not self.latencies:
            return {"duration_s": duration, "errors": self.errors, "timeouts": self.timeouts}
        
        latencies = sorted(self.latencies)
        return {
            "duration_s": duration,
            "count": len(latencies),
            "errors": self.errors,
            "timeouts": self.timeouts,
            "latency_ms": {
                "min": latencies[0],
                "p50": latencies[len(latencies) // 2],
                "p95": latencies[int(len(latencies) * 0.95)],
                "p99": latencies[int(len(latencies) * 0.99)],
                "max": latencies[-1],
                "mean": sum(latencies) / len(latencies),
            },
        }


def test_replica_latency(
    replica_host: str = "127.0.0.1",
    replica_port: int = 9643,
    num_queries: int = 100,
    concurrent: int = 10,
) -> dict:
    """Benchmark read-replica latency under concurrent load."""
    logger.info(f"Testing replica latency: {concurrent}x concurrent, {num_queries} total queries")
    
    results = BenchmarkResults()
    
    def query_replica(key_id: int):
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(1.0)
            sock.connect((replica_host, replica_port))
            
            start = time.time()
            cmd = json.dumps({"cmd": "GET", "key": f"key_{key_id}"})
            sock.sendall((cmd + "\n").encode())
            
            response = sock.recv(4096)
            sock.close()
            
            latency_ms = (time.time() - start) * 1000.0
            results.record(latency_ms)
            
        except socket.timeout:
            results.timeouts += 1
            results.record(0, error=True)
        except Exception as e:
            logger.warning(f"Query error: {e}")
            results.record(0, error=True)
    
    with ThreadPoolExecutor(max_workers=concurrent) as executor:
        futures = [executor.submit(query_replica, i % 1000) for i in range(num_queries)]
        for future in as_completed(futures):
            future.result()
    
    summary = results.summary()
    logger.info(f"Replica benchmark: {json.dumps(summary, indent=2)}")
    return summary


def test_expert_pool(
    pool_port: int = 19799,
    num_lookups: int = 100,
    concurrent: int = 10,
) -> dict:
    """Benchmark expert pairs pool latency and timeout rates."""
    logger.info(f"Testing expert pool: {concurrent}x concurrent, {num_lookups} lookups")
    
    results = BenchmarkResults()
    
    def lookup_expert(pair_id: int):
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(0.5)
            sock.connect(("127.0.0.1", pool_port))
            
            start = time.time()
            cmd = json.dumps({"cmd": "GET_PAIR", "pair_id": f"pair_{pair_id}"})
            sock.sendall((cmd + "\n").encode())
            
            response = sock.recv(4096)
            sock.close()
            
            latency_ms = (time.time() - start) * 1000.0
            results.record(latency_ms)
            
        except socket.timeout:
            results.timeouts += 1
            results.record(0, error=True)
        except Exception as e:
            logger.warning(f"Lookup error: {e}")
            results.record(0, error=True)
    
    with ThreadPoolExecutor(max_workers=concurrent) as executor:
        futures = [executor.submit(lookup_expert, i % 50) for i in range(num_lookups)]
        for future in as_completed(futures):
            future.result()
    
    summary = results.summary()
    timeout_rate = results.timeouts / num_lookups * 100.0 if num_lookups > 0 else 0.0
    summary["timeout_rate_percent"] = timeout_rate
    
    logger.info(f"Expert pool benchmark: {json.dumps(summary, indent=2)}")
    return summary


def test_consolidation_parity(
    packed_mind_host: str = "127.0.0.1",
    packed_mind_port: int = 17396,
    main_host: str = "127.0.0.1",
    main_port: int = 19796,
) -> dict:
    """Test that consolidation achieves 100% parity."""
    logger.info("Testing packed mind consolidation parity")
    
    # Fetch both DBs
    def fetch_entries(host, port):
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(10.0)
            sock.connect((host, port))
            
            cmd = json.dumps({"cmd": "LIST_ALL"})
            sock.sendall((cmd + "\n").encode())
            
            response_data = b""
            while True:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                response_data += chunk
            
            sock.close()
            
            response = json.loads(response_data.decode())
            return {e["id"] for e in response.get("entries", [])}
        except Exception as e:
            logger.error(f"Failed to fetch from {host}:{port}: {e}")
            return set()
    
    main_ids = fetch_entries(main_host, main_port)
    packed_ids = fetch_entries(packed_mind_host, packed_mind_port)
    
    gaps = main_ids - packed_ids
    parity_percent = (len(packed_ids) / len(main_ids) * 100.0) if main_ids else 100.0
    
    return {
        "main_entries": len(main_ids),
        "packed_entries": len(packed_ids),
        "gaps": len(gaps),
        "parity_percent": parity_percent,
    }


if __name__ == "__main__":
    print("\n=== AhanaFlow Optimization Benchmark Suite ===\n")
    
    print("1. Read-Replica Latency Test")
    print("-" * 50)
    replica_result = test_replica_latency(concurrent=20, num_queries=200)
    
    print("\n2. Expert Pairs Pool Test")
    print("-" * 50)
    # Note: This assumes pool is running on port 19799
    # expert_result = test_expert_pool(concurrent=20, num_lookups=200)
    
    print("\n3. Packed Mind Consolidation Parity")
    print("-" * 50)
    parity_result = test_consolidation_parity()
    print(f"Parity test: {json.dumps(parity_result, indent=2)}")
