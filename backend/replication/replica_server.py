"""Read-replica TCP server for AhanaFlow routing queries.

Exposes replica state via JSON protocol on separate port (9643 by default).
Routes read operations to replica, isolating from primary write traffic.
"""

from __future__ import annotations

import json
import logging
import socketserver
from pathlib import Path
from typing import Any

from .replica_engine import ReplicaStateEngine

logger = logging.getLogger(__name__)


class _ReplicaHandler(socketserver.StreamRequestHandler):
    """Handle read-only queries from replica."""

    def handle(self) -> None:
        engine: ReplicaStateEngine = self.server.engine  # type: ignore[attr-defined]
        client_ip = self.client_address[0]

        try:
            while True:
                line = self.rfile.readline()
                if not line:
                    break
                line = line.strip()
                if not line:
                    continue

                try:
                    command = json.loads(line)
                    response = self._dispatch(command, engine)
                except json.JSONDecodeError as e:
                    response = {"ok": False, "error": f"JSON parse error: {e}"}
                except Exception as e:
                    response = {"ok": False, "error": f"Internal error: {e}"}

                self.wfile.write((json.dumps(response) + "\n").encode())
        except Exception as e:
            logger.debug(f"Client {client_ip} disconnected: {e}")

    def _dispatch(self, cmd: dict[str, Any], engine: ReplicaStateEngine) -> dict[str, Any]:
        """Dispatch read-only commands to replica."""
        operation = cmd.get("cmd", "").upper()

        if operation == "GET":
            key = cmd.get("key")
            if not key:
                return {"ok": False, "error": "missing key"}
            value = engine.get(key)
            return {"ok": True, "value": value}

        elif operation == "MGET":
            keys = cmd.get("keys", [])
            if not keys:
                return {"ok": False, "error": "missing keys"}
            values = engine.mget(keys)
            return {"ok": True, "values": values}

        elif operation == "METRICS":
            metrics = engine.metrics()
            return {
                "ok": True,
                "metrics": {
                    "lag_ms": metrics.lag_ms,
                    "last_sync_ts": metrics.last_sync_ts,
                    "total_syncs": metrics.total_syncs,
                    "failed_syncs": metrics.failed_syncs,
                    "bytes_synced": metrics.bytes_synced,
                },
            }

        elif operation == "PING":
            return {"ok": True, "result": "PONG"}

        else:
            return {"ok": False, "error": f"command not supported on replica: {operation}"}


class _ThreadedTCPServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    allow_reuse_address = True
    daemon_threads = True


class ReplicaStateServer:
    """TCP server for read-only replica queries.
    
    Runs on separate port (9643 by default) and routes all read operations
    to the replica engine, isolating from primary writes on port 9633.
    """

    def __init__(
        self,
        primary_host: str = "127.0.0.1",
        primary_port: int = 9633,
        replica_host: str = "127.0.0.1",
        replica_port: int = 9643,
        replica_wal_path: str | Path = "./replica_server.wal",
        sync_interval_ms: float = 10.0,
    ) -> None:
        self._engine = ReplicaStateEngine(
            primary_host=primary_host,
            primary_port=primary_port,
            replica_wal_path=replica_wal_path,
            sync_interval_ms=sync_interval_ms,
        )
        self._srv = _ThreadedTCPServer((replica_host, replica_port), _ReplicaHandler)
        self._srv.engine = self._engine  # type: ignore[attr-defined]
        self._replica_host = replica_host
        self._replica_port = replica_port

    @property
    def address(self) -> tuple[str, int]:
        return (self._replica_host, self._replica_port)

    def start(self) -> None:
        """Start the replica engine and server."""
        self._engine.start()
        logger.info(f"ReplicaStateServer listening on {self._replica_host}:{self._replica_port}")

    def serve_forever(self) -> None:
        """Block and serve requests."""
        try:
            self.start()
            self._srv.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            self.shutdown()

    def shutdown(self) -> None:
        """Stop the replica and server."""
        self._engine.stop()
        self._srv.shutdown()
        self._srv.server_close()
        logger.info("ReplicaStateServer shutdown")

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, *args):
        self.shutdown()
