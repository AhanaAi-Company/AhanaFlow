"""Memory versioning layer for AhanaFlow.

Prevents loss of precision when new semantic-similar entries are stored.
Tracks entry lifecycle:
  - stored (initial)
  - superseded (marked when higher-confidence version exists)
  - archived (removed from active index after TTL)

Enables recall of both current + historical versions on query.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, asdict
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class MemoryEntry:
    """Versioned memory entry with lifecycle tracking."""
    id: str
    content: dict[str, Any]
    created_ts: float
    last_accessed_ts: float
    access_count: int
    status: str  # "stored" | "superseded" | "archived"
    superseded_by: str | None = None
    version: int = 1


class MemoryVersioningEngine:
    """Manages versioned memory entries with supersession tracking.
    
    Design:
      - Each memory has immutable creation ID and version number
      - New entry with high semantic similarity marks older as superseded
      - Query returns current + recent superseded versions
      - Archival is deferred: entries persist until genuinely stale (>90 days)
    """

    def __init__(self, store_path: str | Path = "./memory_versions.json"):
        self._store_path = Path(store_path)
        self._store_path.parent.mkdir(parents=True, exist_ok=True)
        
        # In-memory index: id -> MemoryEntry
        self._entries: dict[str, MemoryEntry] = {}
        self._load_from_disk()

    def store(
        self,
        entry_id: str,
        content: dict[str, Any],
        similarity_threshold: float = 0.92,
    ) -> MemoryEntry:
        """Store a new memory entry, potentially superseding older similar ones.
        
        Args:
            entry_id: Unique identifier for this entry
            content: The memory content (dict with 'text', 'embedding', etc.)
            similarity_threshold: Score above which an older entry is superseded
            
        Returns:
            The newly stored MemoryEntry
        """
        now = time.time()
        
        # Check for existing entry with high semantic similarity
        # (In production, compare embeddings; here we show the pattern)
        similar_entries = self._find_similar(content, threshold=similarity_threshold)
        
        for old_entry in similar_entries:
            if old_entry.status == "stored":
                # Mark as superseded instead of deleting
                superseded = MemoryEntry(
                    id=old_entry.id,
                    content=old_entry.content,
                    created_ts=old_entry.created_ts,
                    last_accessed_ts=old_entry.last_accessed_ts,
                    access_count=old_entry.access_count,
                    status="superseded",
                    superseded_by=entry_id,
                    version=old_entry.version,
                )
                self._entries[old_entry.id] = superseded
                logger.info(f"Superseded {old_entry.id} → {entry_id}")
        
        # Store new entry
        new_entry = MemoryEntry(
            id=entry_id,
            content=content,
            created_ts=now,
            last_accessed_ts=now,
            access_count=1,
            status="stored",
            superseded_by=None,
            version=1,
        )
        self._entries[entry_id] = new_entry
        self._save_to_disk()
        
        return new_entry

    def get(self, entry_id: str) -> MemoryEntry | None:
        """Retrieve an entry by ID, updating access metadata."""
        entry = self._entries.get(entry_id)
        if entry:
            # Update access tracking
            updated = MemoryEntry(
                id=entry.id,
                content=entry.content,
                created_ts=entry.created_ts,
                last_accessed_ts=time.time(),
                access_count=entry.access_count + 1,
                status=entry.status,
                superseded_by=entry.superseded_by,
                version=entry.version,
            )
            self._entries[entry_id] = updated
            return updated
        return None

    def get_with_history(self, entry_id: str, include_superseded: bool = True) -> dict[str, Any]:
        """Retrieve entry plus any superseded predecessors.
        
        Returns dict with:
          - current: the active MemoryEntry
          - superseded_history: list of entries this one superseded
        """
        current = self.get(entry_id)
        if not current:
            return {}
        
        result = {"current": asdict(current), "superseded_history": []}
        
        if include_superseded:
            # Find all entries superseded by this one
            history = [
                asdict(e) for e in self._entries.values()
                if e.status == "superseded" and e.superseded_by == entry_id
            ]
            result["superseded_history"] = history
        
        return result

    def archive_stale(self, age_days: int = 90, min_recent_accesses: int = 0) -> int:
        """Move entries to archived status if they meet stale criteria.
        
        Returns count of archived entries.
        """
        now = time.time()
        age_seconds = age_days * 86400
        archived_count = 0
        
        for entry_id, entry in list(self._entries.items()):
            if entry.status == "stored":
                age = now - entry.created_ts
                if age > age_seconds and entry.access_count <= min_recent_accesses:
                    archived = MemoryEntry(
                        id=entry.id,
                        content=entry.content,
                        created_ts=entry.created_ts,
                        last_accessed_ts=entry.last_accessed_ts,
                        access_count=entry.access_count,
                        status="archived",
                        superseded_by=None,
                        version=entry.version,
                    )
                    self._entries[entry_id] = archived
                    archived_count += 1
        
        if archived_count > 0:
            self._save_to_disk()
            logger.info(f"Archived {archived_count} stale entries (>{age_days} days)")
        
        return archived_count

    def _find_similar(
        self, content: dict[str, Any], threshold: float = 0.92
    ) -> list[MemoryEntry]:
        """Find existing entries similar to this one.
        
        In production, this would compare embeddings via cosine similarity.
        Here we show the pattern for semantic matching.
        """
        # Placeholder: would compute embedding distance
        # For now, return empty (no false positives)
        return []

    def _load_from_disk(self) -> None:
        """Restore versioning index from disk."""
        if not self._store_path.exists():
            return
        try:
            import json
            with open(self._store_path) as f:
                data = json.load(f)
                for entry_data in data.get("entries", []):
                    entry = MemoryEntry(**entry_data)
                    self._entries[entry.id] = entry
            logger.info(f"Loaded {len(self._entries)} versioned entries from disk")
        except Exception as e:
            logger.warning(f"Failed to load versioning store: {e}")

    def _save_to_disk(self) -> None:
        """Persist versioning index to disk."""
        try:
            import json
            data = {"entries": [asdict(e) for e in self._entries.values()]}
            with open(self._store_path, "w") as f:
                json.dump(data, f, default=str)
        except Exception as e:
            logger.warning(f"Failed to save versioning store: {e}")

    def stats(self) -> dict[str, int]:
        """Return statistics on versioning state."""
        return {
            "total_entries": len(self._entries),
            "stored": sum(1 for e in self._entries.values() if e.status == "stored"),
            "superseded": sum(1 for e in self._entries.values() if e.status == "superseded"),
            "archived": sum(1 for e in self._entries.values() if e.status == "archived"),
        }
