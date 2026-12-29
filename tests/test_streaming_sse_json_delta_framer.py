import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from streaming_sse_json_delta_framer import (
    BackpressurePolicy,
    SSEJsonDeltaFramer,
    StreamFramerError,
)
from streaming_sse_json_delta_framer.cli import main


class TestStreamingSseJsonDeltaFramer(unittest.TestCase):
    def test_coalesces_split_chunks_and_tool_call_json_fragments(self):
        framer = SSEJsonDeltaFramer()
        chunks = [
            'data: {"choices":[{"delta":{"content":"Hi"}}]}\r\n\r',
            '\ndata: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","function":{"name":"sum","arguments":"{\\"a\\":"}}]}}]}\n\n',
            'data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"1,\\"b\\":2}"}}]}}]}\n\n',
            'data: [DONE]\n\n',
        ]
        for c in chunks:
            framer.feed(c)
        snap = framer.drain_snapshot()
        self.assertTrue(snap.done)
        self.assertEqual(snap.text_content, "Hi")
        self.assertEqual(len(snap.tool_calls), 1)
        self.assertTrue(snap.tool_calls[0].valid_json)
        self.assertEqual(snap.tool_calls[0].parsed_arguments, {"a": 1, "b": 2})

    def test_multiline_data_and_malformed_frame_recovery(self):
        framer = SSEJsonDeltaFramer()
        framer.feed('event: delta\n: heartbeat\ndata: {"delta":\ndata: {"text":"ok"}}\n\n')
        framer.feed('data: {not-valid-json\n\n')
        framer.feed('data: {"delta":{"text":"!"}}\n\n')
        snap = framer.drain_snapshot()
        self.assertEqual(snap.text_content, "ok!")
        self.assertEqual(len(snap.malformed_frames), 1)

    def test_backpressure_pause_raises_and_drop_oldest_recovers(self):
        pause_framer = SSEJsonDeltaFramer(max_pending_events=2, backpressure_policy=BackpressurePolicy.PAUSE)
        pause_framer.feed('data: {"delta":{"text":"1"}}\n\ndata: {"delta":{"text":"2"}}\n\n')
        self.assertTrue(pause_framer.backpressure_active)
        with self.assertRaises(StreamFramerError):
            pause_framer.feed('data: {"delta":{"text":"3"}}\n\n')

        drop_framer = SSEJsonDeltaFramer(max_pending_events=2, backpressure_policy=BackpressurePolicy.DROP_OLDEST)
        drop_framer.feed(
            'data: {"delta":{"text":"1"}}\n\n'
            'data: {"delta":{"text":"2"}}\n\n'
            'data: {"delta":{"text":"3"}}\n\n'
        )
        snap = drop_framer.drain_snapshot()
        self.assertEqual(snap.dropped_events, 1)
        self.assertEqual(snap.text_content, "23")

    def test_max_buffer_bytes_guard_rejects_oversized_unterminated_line(self):
        framer = SSEJsonDeltaFramer(max_buffer_bytes=32)
        with self.assertRaises(StreamFramerError):
            framer.feed("data: " + ("x" * 64))

    def test_accepts_bytes_and_handles_incomplete_tool_json(self):
        framer = SSEJsonDeltaFramer()
        framer.feed(b'data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":"f","arguments":"{\\"k\\":1"}}]}}]}\n\n')
        snap = framer.drain_snapshot()
        self.assertFalse(snap.tool_calls[0].valid_json)
        self.assertEqual(snap.tool_calls[0].arguments_raw, '{"k":1')

    def test_cli_demo_and_input_file(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = main(["--demo", "--json"])
        self.assertEqual(rc, 0)
        demo_out = json.loads(buf.getvalue())
        self.assertTrue(demo_out["snapshot"]["done"])
        self.assertEqual(demo_out["snapshot"]["tool_calls"][0]["parsed_arguments"], {"city": "NYC"})

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "stream.sse"
            p.write_text('data: {"delta":{"text":"hello"}}\n\ndata: [DONE]\n\n', encoding="utf-8")
            out = io.StringIO()
            with redirect_stdout(out):
                rc2 = main(["--input", str(p), "--json"])
            self.assertEqual(rc2, 0)
            self.assertEqual(json.loads(out.getvalue())["text_content"], "hello")


if __name__ == "__main__":
    unittest.main()
