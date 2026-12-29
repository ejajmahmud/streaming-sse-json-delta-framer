"""Incremental SSE Chunk Parser, Tool-Call JSON Fragment Coalescer, and Backpressure Guard."""
from .core import (
    BackpressurePolicy,
    MalformedFrame,
    SSEEvent,
    SSEJsonDeltaFramer,
    StreamFramerError,
    StreamSnapshot,
    ToolCallAssembly,
)

__version__ = "0.1.0"
__all__ = [
    "BackpressurePolicy",
    "MalformedFrame",
    "SSEEvent",
    "SSEJsonDeltaFramer",
    "StreamFramerError",
    "StreamSnapshot",
    "ToolCallAssembly",
]
