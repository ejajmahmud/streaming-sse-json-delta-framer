"""CLI entrypoint for streaming-sse-json-delta-framer."""
import argparse
import json
import sys
from pathlib import Path
from typing import List, Optional

from .core import BackpressurePolicy, SSEJsonDeltaFramer, StreamFramerError


def _demo_chunks() -> List[str]:
    return [
        ': keepalive\n\ndata: {"choices":[{"delta":{"content":"Checking "}}]}\n\n',
        'data: {"choices":[{"delta":{"content":"weather..."}}]}\n\n',
        'data: {broken json frame\n\n',
        'data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_9","function":{"name":"get_weather","arguments":"{\\"city\\":"}}]}}]}\n',
        '\ndata: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\\"NYC\\"}"}}]}}]}\n\n',
        'data: [DONE]\n\n',
    ]


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="streaming-sse-json-delta-framer",
        description="Incrementally frame SSE chunks and coalesce partial tool-call JSON fragments.",
    )
    parser.add_argument("--demo", action="store_true", help="Run built-in split-chunk SSE coalescing demo")
    parser.add_argument("--input", type=str, help="Path to raw SSE text or JSON array of chunks")
    parser.add_argument("--drop-oldest", action="store_true", help="Use DROP_OLDEST backpressure policy")
    parser.add_argument("--json", action="store_true", help="Emit JSON output")
    args = parser.parse_args(argv)

    policy = BackpressurePolicy.DROP_OLDEST if args.drop_oldest else BackpressurePolicy.PAUSE
    framer = SSEJsonDeltaFramer(backpressure_policy=policy)

    if args.demo:
        for ch in _demo_chunks():
            framer.feed(ch)
        snap = framer.drain_snapshot()
        if args.json:
            print(json.dumps({"demo": True, "snapshot": snap.to_dict()}, indent=2))
        else:
            print(
                f"done={snap.done} text={snap.text_content!r} "
                f"tools={len(snap.tool_calls)} malformed={len(snap.malformed_frames)}"
            )
        return 0

    if not args.input:
        parser.error("Provide --input <path> or --demo")

    try:
        raw_text = Path(args.input).read_text(encoding="utf-8")
        try:
            maybe = json.loads(raw_text)
            chunks = maybe if isinstance(maybe, list) else [raw_text]
        except json.JSONDecodeError:
            chunks = [raw_text]
        for ch in chunks:
            framer.feed(str(ch))
        snap = framer.drain_snapshot()
    except (OSError, StreamFramerError) as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 2

    if args.json:
        print(json.dumps(snap.to_dict(), indent=2))
    else:
        print(
            f"done={snap.done} events={snap.events_processed} "
            f"tools={len(snap.tool_calls)} malformed={len(snap.malformed_frames)}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
