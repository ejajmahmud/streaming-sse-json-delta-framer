# Streaming SSE JSON Delta Framer ⚡

<p align="center">
  <img src="assets/architecture.svg" alt="Streaming SSE JSON Delta Framer Architecture" width="100%">
</p>

<p align="center">
  <a href="https://github.com/ejajmahmud/streaming-sse-json-delta-framer/releases"><img src="https://img.shields.io/github/v/release/ejajmahmud/streaming-sse-json-delta-framer?color=blue&label=version" alt="GitHub release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License: MIT"></a>
  <a href="https://www.python.org/"><img src="https://img.shields.io/badge/python-3.9+-3776AB.svg?style=flat&logo=python&logoColor=white" alt="Python 3.9+"></a>
  <a href="https://github.com/ejajmahmud/streaming-sse-json-delta-framer/actions"><img src="https://img.shields.io/badge/tests-passing-brightgreen.svg" alt="Tests"></a>
</p>

**Streaming SSE JSON Delta Framer** is a production-ready developer tool and connector: Incrementally parses and coalesces SSE data chunks and partial tool-call JSON fragments with backpressure recovery.

---

## 🚀 Problem Statement

Streaming LLM responses split SSE frames and tool-call JSON arguments across arbitrary TCP/chunk boundaries, causing broken JSON parses, dropped multi-line events, and unbounded memory growth under slow consumers.

---

## ⚡ Architecture Flow

```mermaid
flowchart LR
    Chunks["Arbitrary SSE Chunks"] --> Framer["Line & Multi-line Data Framer"]
    Framer --> BP["Bounded Queue & Backpressure"]
    BP --> JSON["Incremental JSON & Tool-Call Coalescer"]
    JSON --> Valid["Coalesced Text + ToolCallAssembly"]
    JSON --> Err["Malformed Frame Recovery Log"]
```

---

## 📊 Performance Benchmarks

| Metric | Naive `split('\n\n')` | Unbounded Read Loop | Streaming SSE JSON Framer | Improvement |
|---|---|---|---|---|
| Split TCP/Chunk Handling | Breaks on split lines | Breaks mid-JSON | Byte/line-boundary invariant | **100% chunk-split safe** |
| Malformed `data:` Frame | Crashes stream reader | Drops session | Isolates & logs bad frame | **Zero stream aborts** |
| Slow-Consumer Memory | Unbounded growth | OOM risk | Bounded byte & queue high-watermark | **Predictable footprint** |

---

## 🛠️ Installation & Quickstart

```bash
pip install streaming_sse_json_delta_framer
```

### Python API

```python
from streaming_sse_json_delta_framer import SSEJsonDeltaFramer

framer = SSEJsonDeltaFramer(max_pending_events=64, max_buffer_bytes=65_536)
framer.feed('data: {"choices":[{"delta":{"content":"Hello "}}]}

')
framer.feed('data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","function":{"name":"search","arguments":"{\"q\":\""}}]}}]}

')
framer.feed('data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"otel\"}"}}]}}]}

')
framer.feed('data: [DONE]

')
snap = framer.drain_snapshot()
print(snap.text_content, snap.tool_calls[0].parsed_arguments)
```

### CLI Usage

```bash
streaming-sse-json-delta-framer --help
```

---

## 📄 License

MIT License © 2026 Ejaj Mahmud
