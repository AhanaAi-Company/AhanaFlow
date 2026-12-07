"""Expert Pairs connection pool and queuing layer.

Wraps expert pairs service (port 19798) with thread-pool concurrency
and priority-based request queueing to prevent timeouts under load.

Target SLA: <20ms per lookup @ 10x concurrent load
"""

from __future__ import annotations

import logging
import queue
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable

logger = logging.getLogger(__name__)


class RequestPriority(Enum):
    """Request priority levels."""
    CRITICAL = 1    # Chief of Staff routing queries
    HIGH = 2        # Interactive agent queries
    NORMAL = 3      # Batch / background queries
    LOW = 4         # Analytics / offline jobs


@dataclass
class ExpertPairRequest:
    """Queued expert pair lookup request."""
    request_id: str
    pair_id: str
    priority: RequestPriority
    callback: Callable[[dict[str, Any]], None]
    created_ts: float
    timeout_ms: float = 500.0


class ExpertPairPool:
    """Thread-pool executor for expert pairs service.
    
    Maintains:
      - Worker thread pool (8–16 threads)
      - Priority queue for requests
      - Per-request timeout retry logic
      - Latency histogram for SLA monitoring
    """

    def __init__(
        self,
        num_workers: int = 12,
        expert_pairs_port: int = 19798,
        expert_pairs_host: str = "127.0.0.1",
    ):
        self._num_workers = num_workers
        self._host = expert_pairs_host
        self._port = expert_pairs_port
        
        # Thread pool
        self._executor = ThreadPoolExecutor(max_workers=num_workers, thread_name_prefix="expert-pairs")
        
        # Priority queue: (priority_value, request)
        self._request_queue: queue.PriorityQueue[tuple[int, ExpertPairRequest]] = (
            queue.PriorityQueue()
        )
        
        # Worker threads
        self._worker_threads: list[threading.Thread] = []
        self._running = False
        
        # Metrics
        self._total_requests = 0
        self._total_completions = 0
        self._total_timeouts = 0
        self._latencies: list[float] = []  # milliseconds
        self._latencies_lock = threading.Lock()

    def start(self) -> None:
        """Start worker threads."""
        if self._running:
            return
        self._running = True
        
        for i in range(self._num_workers):
            thread = threading.Thread(
                target=self._worker_loop,
                name=f"expert-pairs-worker-{i}",
                daemon=True,
            )
            thread.start()
            self._worker_threads.append(thread)
        
        logger.info(f"ExpertPairPool started with {self._num_workers} workers on {self._host}:{self._port}")

    def stop(self) -> None:
        """Stop worker threads."""
        self._running = False
        for thread in self._worker_threads:
            thread.join(timeout=5.0)
        self._executor.shutdown(wait=True)
        logger.info("ExpertPairPool stopped")

    def enqueue(
        self,
        pair_id: str,
        callback: Callable[[dict[str, Any]], None],
        priority: RequestPriority = RequestPriority.NORMAL,
        timeout_ms: float = 500.0,
    ) -> str:
        """Enqueue a lookup request.
        
        Args:
            pair_id: ID of the expert pair to look up
            callback: Called with result or error
            priority: Request priority level
            timeout_ms: Timeout in milliseconds
            
        Returns:
            request_id for tracking
        """
        request_id = f"ep-{time.time_ns()}"
        request = ExpertPairRequest(
            request_id=request_id,
            pair_id=pair_id,
            priority=priority,
            callback=callback,
            created_ts=time.time(),
            timeout_ms=timeout_ms,
        )
        
        self._request_queue.put((priority.value, request))
        self._total_requests += 1
        
        return request_id

    def _worker_loop(self) -> None:
        """Worker thread main loop."""
        while self._running:
            try:
                # Get highest-priority request (lowest priority.value)
                try:
                    _, request = self._request_queue.get(timeout=1.0)
                except queue.Empty:
                    continue
                
                self._handle_request(request)
            except Exception as e:
                logger.error(f"Worker error: {e}")

    def _handle_request(self, request: ExpertPairRequest) -> None:
        """Execute a single lookup request with timeout retry."""
        import socket
        import json
        
        start_time = time.time()
        retries = 2
        last_error = None
        
        for attempt in range(retries):
            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                timeout_sec = request.timeout_ms / 1000.0
                sock.settimeout(timeout_sec)
                
                sock.connect((self._host, self._port))
                
                # Send lookup command
                cmd = json.dumps({"cmd": "GET_PAIR", "pair_id": request.pair_id})
                sock.sendall((cmd + "\n").encode())
                
                # Read response
                response_data = b""
                while True:
                    chunk = sock.recv(4096)
                    if not chunk:
                        break
                    response_data += chunk
                
                sock.close()
                
                # Parse response
                response = json.loads(response_data.decode())
                elapsed_ms = (time.time() - start_time) * 1000.0
                
                # Record latency
                with self._latencies_lock:
                    self._latencies.append(elapsed_ms)
                    if len(self._latencies) > 10000:
                        self._latencies = self._latencies[-5000:]  # keep tail
                
                self._total_completions += 1
                request.callback(response)
                return
                
            except socket.timeout:
                last_error = f"Timeout attempt {attempt+1}/{retries}"
                if attempt < retries - 1:
                    time.sleep(0.01 * (2 ** attempt))  # exponential backoff
            except Exception as e:
                last_error = str(e)
                if attempt < retries - 1:
                    time.sleep(0.01)
        
        # All retries exhausted
        self._total_timeouts += 1
        logger.warning(f"Request {request.request_id} timed out: {last_error}")
        request.callback({"ok": False, "error": f"timeout: {last_error}"})

    def metrics(self) -> dict[str, Any]:
        """Return pool metrics."""
        with self._latencies_lock:
            if self._latencies:
                latencies = sorted(self._latencies)
                p50 = latencies[int(len(latencies) * 0.50)]
                p95 = latencies[int(len(latencies) * 0.95)]
                p99 = latencies[int(len(latencies) * 0.99)]
            else:
                p50 = p95 = p99 = 0.0
        
        return {
            "total_requests": self._total_requests,
            "total_completions": self._total_completions,
            "total_timeouts": self._total_timeouts,
            "queue_size": self._request_queue.qsize(),
            "latency_p50_ms": p50,
            "latency_p95_ms": p95,
            "latency_p99_ms": p99,
        }

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, *args):
        self.stop()
