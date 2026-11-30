"""Backward-compatible re-exports for the SQLite state store (`simvalet.store`)."""

from .store import (
    CURRENT_SCHEMA_VERSION,
    SCHEMA_V1_SQL,
    SimvaletError,
    StaleFenceError,
    StateDB,
    canonical_tags,
    new_id,
    tag_fingerprint,
)

__all__ = [
    "CURRENT_SCHEMA_VERSION",
    "SCHEMA_V1_SQL",
    "SimvaletError",
    "StaleFenceError",
    "StateDB",
    "canonical_tags",
    "new_id",
    "tag_fingerprint",
]
