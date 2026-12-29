"""Core incremental SSE framer, tool-call JSON delta coalescer, and backpressure handler."""
import json
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional


class StreamFramerError(RuntimeError):
    """Raised on invalid framer config or backpressure pause overflow."""


class BackpressurePolicy(str, Enum):
    """Behavior when pending consumer queue exceeds max_pending_events."""

    PAUSE = "pause"
    DROP_OLDEST = "drop_oldest"


@dataclass(frozen=True)
class SSEEvent:
    """Single parsed Server-Sent Event frame."""

    event: str
    data: str
    event_id: Optional[str] = None
    retry_ms: Optional[int] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "event": self.event,
            "data": self.data,
            "event_id": self.event_id,
            "retry_ms": self.retry_ms,
        }


@dataclass(frozen=True)
class MalformedFrame:
    """Recorded malformed SSE JSON payload recovered without aborting the stream."""

    raw_data: str
    error: str

    def to_dict(self) -> Dict[str, str]:
        return {"raw_data": self.raw_data, "error": self.error}


@dataclass
class ToolCallAssembly:
    """Coalesced streaming tool call across multiple delta chunks."""

    index: int
    call_id: str = ""
    name: str = ""
    arguments_raw: str = ""
    parsed_arguments: Optional[Any] = None
    valid_json: bool = False

    def to_dict(self) -> Dict[str, Any]:
        return {
            "index": self.index,
            "call_id": self.call_id,
            "name": self.name,
            "arguments_raw": self.arguments_raw,
            "parsed_arguments": self.parsed_arguments,
            "valid_json": self.valid_json,
        }


@dataclass(frozen=True)
class StreamSnapshot:
    """Coalesced assistant text, tool calls, and diagnostics produced by the framer."""

    done: bool
    events_processed: int
    dropped_events: int
    backpressure_active: bool
    text_content: str
    tool_calls: List[ToolCallAssembly]
    malformed_frames: List[MalformedFrame]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "done": self.done,
            "events_processed": self.events_processed,
            "dropped_events": self.dropped_events,
            "backpressure_active": self.backpressure_active,
            "text_content": self.text_content,
            "tool_calls": [tc.to_dict() for tc in self.tool_calls],
            "malformed_frames": [mf.to_dict() for mf in self.malformed_frames],
        }


class SSEJsonDeltaFramer:
    """Stateful incremental SSE parser and JSON delta coalescer with bounded buffers."""

    def __init__(
        self,
        max_buffer_bytes: int = 1_048_576,
        max_pending_events: int = 256,
        backpressure_policy: BackpressurePolicy = BackpressurePolicy.PAUSE,
    ) -> None:
        if max_buffer_bytes <= 0 or max_pending_events <= 0:
            raise StreamFramerError("max_buffer_bytes and max_pending_events must be positive")
        self.max_buffer_bytes = max_buffer_bytes
        self.max_pending_events = max_pending_events
        self.backpressure_policy = backpressure_policy

        self._line_buffer: str = ""
        self._cur_event: str = "message"
        self._cur_data_lines: List[str] = []
        self._cur_id: Optional[str] = None
        self._cur_retry: Optional[int] = None

        self._pending_events: List[SSEEvent] = []
        self.dropped_events: int = 0
        self.events_processed: int = 0
        self.done: bool = False
        self._text_parts: List[str] = []
        self._tool_calls: Dict[int, ToolCallAssembly] = {}
        self.malformed_frames: List[MalformedFrame] = []

    @property
    def backpressure_active(self) -> bool:
        return len(self._pending_events) >= self.max_pending_events

    def _dispatch_event(self) -> None:
        if not self._cur_data_lines and self._cur_event == "message" and self._cur_id is None:
            return
        evt = SSEEvent(
            event=self._cur_event or "message",
            data="\n".join(self._cur_data_lines),
            event_id=self._cur_id,
            retry_ms=self._cur_retry,
        )
        self._cur_event = "message"
        self._cur_data_lines = []
        self._cur_retry = None

        if len(self._pending_events) >= self.max_pending_events:
            if self.backpressure_policy == BackpressurePolicy.PAUSE:
                raise StreamFramerError("Pending event queue reached max_pending_events; drain events before feeding")
            self._pending_events.pop(0)
            self.dropped_events += 1
        self._pending_events.append(evt)

    def _process_line(self, line: str) -> None:
        if line == "":
            self._dispatch_event()
            return
        if line.startswith(":"):
            return  # SSE comment / keepalive heartbeat
        if ":" in line:
            field_name, value = line.split(":", 1)
            if value.startswith(" "):
                value = value[1:]
        else:
            field_name, value = line, ""

        if field_name == "event":
            self._cur_event = value
        elif field_name == "data":
            self._cur_data_lines.append(value)
        elif field_name == "id":
            if "\x00" not in value:
                self._cur_id = value
        elif field_name == "retry" and value.isdigit():
            self._cur_retry = int(value)

    def feed(self, chunk: Any) -> int:
        """Feed a str or bytes chunk into the SSE framer; returns newly queued event count."""
        if isinstance(chunk, (bytes, bytearray)):
            text = bytes(chunk).decode("utf-8", errors="replace")
        elif isinstance(chunk, str):
            text = chunk
        else:
            raise StreamFramerError("chunk must be str or bytes")

        # Normalize CRLF / CR into LF across chunk boundaries
        combined = (self._line_buffer + text).replace("\r\n", "\n").replace("\r", "\n")
        if len(combined.encode("utf-8")) > self.max_buffer_bytes:
            raise StreamFramerError("Line buffer exceeded max_buffer_bytes without frame boundary")

        before = len(self._pending_events)
        lines = combined.split("\n")
        self._line_buffer = lines.pop()
        for line in lines:
            self._process_line(line)
        return max(0, len(self._pending_events) - before)

    def flush(self) -> int:
        """Flush any trailing buffered line as a final event."""
        before = len(self._pending_events)
        if self._line_buffer:
            self._process_line(self._line_buffer)
            self._line_buffer = ""
        self._dispatch_event()
        return max(0, len(self._pending_events) - before)

    def pop_events(self, limit: Optional[int] = None) -> List[SSEEvent]:
        """Pop up to `limit` queued SSEEvent frames to relieve backpressure."""
        if limit is None or limit >= len(self._pending_events):
            drained = list(self._pending_events)
            self._pending_events.clear()
            return drained
        drained = self._pending_events[:limit]
        del self._pending_events[:limit]
        return drained

    def _apply_payload(self, payload: Dict[str, Any]) -> None:
        # Support OpenAI-style choices[0].delta and direct delta/content envelopes
        delta = payload
        choices = payload.get("choices")
        if isinstance(choices, list) and choices and isinstance(choices[0], dict):
            delta = choices[0].get("delta") or choices[0].get("message") or {}
        elif isinstance(payload.get("delta"), dict):
            delta = payload["delta"]

        if isinstance(delta, dict):
            content = delta.get("content") or delta.get("text")
            if isinstance(content, str):
                self._text_parts.append(content)

            tcalls = delta.get("tool_calls")
            if isinstance(tcalls, list):
                for item in tcalls:
                    if not isinstance(item, dict):
                        continue
                    idx = int(item.get("index", 0))
                    asm = self._tool_calls.setdefault(idx, ToolCallAssembly(index=idx))
                    if isinstance(item.get("id"), str) and item["id"]:
                        asm.call_id = item["id"]
                    fn = item.get("function") if isinstance(item.get("function"), dict) else item
                    if isinstance(fn.get("name"), str) and fn["name"]:
                        asm.name = fn["name"]
                    frag = fn.get("arguments")
                    if isinstance(frag, str):
                        asm.arguments_raw += frag
                        try:
                            asm.parsed_arguments = json.loads(asm.arguments_raw)
                            asm.valid_json = True
                        except json.JSONDecodeError:
                            asm.valid_json = False

    def coalesce_pending(self, limit: Optional[int] = None) -> StreamSnapshot:
        """Consume pending SSE events, coalesce JSON deltas, and recover from malformed frames."""
        events = self.pop_events(limit=limit)
        for evt in events:
            self.events_processed += 1
            raw = evt.data.strip()
            if not raw:
                continue
            if raw == "[DONE]":
                self.done = True
                continue
            try:
                parsed = json.loads(raw)
            except json.JSONDecodeError as exc:
                self.malformed_frames.append(MalformedFrame(raw_data=raw, error=str(exc)))
                continue
            if isinstance(parsed, dict):
                self._apply_payload(parsed)
            else:
                self.malformed_frames.append(MalformedFrame(raw_data=raw, error="SSE JSON frame must be an object"))

        return self.snapshot()

    def snapshot(self) -> StreamSnapshot:
        """Return current coalesced text, tool-call assemblies, and stream diagnostics."""
        ordered_tools = [self._tool_calls[k] for k in sorted(self._tool_calls)]
        return StreamSnapshot(
            done=self.done,
            events_processed=self.events_processed,
            dropped_events=self.dropped_events,
            backpressure_active=self.backpressure_active,
            text_content="".join(self._text_parts),
            tool_calls=ordered_tools,
            malformed_frames=list(self.malformed_frames),
        )

    def drain_snapshot(self) -> StreamSnapshot:
        """Flush buffered partial lines and coalesce all pending events into a snapshot."""
        self.flush()
        return self.coalesce_pending()
