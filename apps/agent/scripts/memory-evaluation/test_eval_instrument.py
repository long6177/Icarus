"""Offline tests for evaluation instrumentation boundaries."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import sys
import threading
import types

import httpx
import pytest

from eval_instrument import (
    CURRENT_EXTRACTION,
    Instrumentation,
    TraceCollector,
    suppress_trace,
)


class _Usage:
    def __init__(self, prompt_tokens=10, completion_tokens=2):
        self.prompt_tokens = prompt_tokens
        self.completion_tokens = completion_tokens

    def model_dump(self):
        return {
            "prompt_tokens": self.prompt_tokens,
            "completion_tokens": self.completion_tokens,
            "prompt_cache_hit_tokens": 4,
            "prompt_cache_miss_tokens": 6,
        }


@dataclass
class _ConvertedUsage:
    input_tokens: int
    output_tokens: int


@dataclass
class _Chunk:
    text_delta: str = ""
    reasoning_delta: str = ""
    tool_calls: list | None = None
    usage: object | None = None
    finish_reason: str | None = None


class _Message:
    def __init__(self, role, content):
        self.role = role
        self.content = content
        self.tool_calls = []
        self.tool_call_id = None


@dataclass
class _Part:
    text: str


class _FakeTool:
    def __init__(self, name):
        self.name = name


class _FakeLLM:
    model_name = "fake-model"
    max_tokens = 128
    temperature = 0.0
    reasoning_effort = None

    @staticmethod
    def _convert_usage(usage):
        return _ConvertedUsage(usage.prompt_tokens, usage.completion_tokens)

    async def astream(self, messages, tools=None):
        raw = _Usage()
        yield _Chunk(text_delta="你", usage=self._convert_usage(raw))
        yield _Chunk(text_delta="好", finish_reason="stop")

    async def ainvoke(self, messages, tools=None):
        raw = _Usage()
        return types.SimpleNamespace(
            message=types.SimpleNamespace(
                content=[_Part("好")], tool_calls=[]
            ),
            reasoning=None,
            usage=self._convert_usage(raw),
            finish_reason="stop",
        )


def test_model_requests_record_layer_messages_usage_and_cache_fields():
    async def run():
        collector = TraceCollector(
            hook_getter=lambda: types.SimpleNamespace(
                data={"task_id": "task-main"}, run_id="run-1"
            )
        )
        instrumentation = Instrumentation(collector)
        instrumentation.patch_model_class(_FakeLLM)
        try:
            llm = _FakeLLM()
            messages = [
                _Message("system", [_Part("系统")]),
                _Message("user", [_Part("你好")]),
            ]
            chunks = [chunk async for chunk in llm.astream(messages, [_FakeTool("read")])]
            assert "".join(c.text_delta for c in chunks) == "你好"

            token = CURRENT_EXTRACTION.set("task-main")
            try:
                chunks = [
                    chunk
                    async for chunk in llm.astream(messages, [_FakeTool("read")])
                ]
            finally:
                CURRENT_EXTRACTION.reset(token)
            assert chunks

            await llm.ainvoke(messages)
        finally:
            instrumentation.close()
        return collector

    collector = asyncio.run(run())

    records = collector.all_events()
    assert [r["layer"] for r in records] == ["main", "background", "main"]
    main = records[0]
    assert main["task_id"] == "task-main"
    assert main["run_id"] == "run-1"
    assert main["model"] == "fake-model"
    assert [m["role"] for m in main["request"]["messages"]] == ["system", "user"]
    assert main["request"]["tool_names"] == ["read"]
    assert main["response"]["text"] == "你好"
    assert main["response"]["usage"]["input_tokens"] == 10
    assert main["raw_usage"][0]["prompt_cache_hit_tokens"] == 4
    assert main["duration_seconds"] is not None
    assert records[1]["task_id"] == "task-main"
    assert records[2]["call_kind"] == "ainvoke"


class _Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        body = json.dumps({"ok": True, "echo": payload}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def test_local_http_is_traced_without_headers_and_suppression_skips():
    async def run():
        server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        collector = TraceCollector()
        instrumentation = Instrumentation(collector)
        instrumentation.install_http()
        try:
            url = f"http://127.0.0.1:{server.server_port}/search?x=1"
            with httpx.Client(trust_env=False) as client:
                response = client.post(
                    url,
                    json={"query": "青屿"},
                    headers={"Authorization": "Bearer secret-token"},
                )
                assert response.status_code == 200
            async with httpx.AsyncClient(trust_env=False) as client:
                response = await client.post(url, json={"query": "山雀"})
                assert response.status_code == 200
            with suppress_trace():
                with httpx.Client(trust_env=False) as client:
                    client.get(f"http://127.0.0.1:{server.server_port}/skip")
        finally:
            instrumentation.close()
            server.shutdown()
        return collector

    collector = asyncio.run(run())

    events = collector.all_events()
    assert len(events) == 2
    first = events[0]
    assert first["method"] == "POST"
    assert first["status_code"] == 200
    assert first["request"] == {"query": "青屿"}
    assert first["response"]["echo"] == {"query": "青屿"}
    assert "secret-token" not in json.dumps(first, ensure_ascii=False)
    assert events[1]["request"] == {"query": "山雀"}


def test_extraction_wrapper_tracks_active_count_and_outcome(monkeypatch):
    import logging

    async def original(snapshot, dependencies, *, logger):
        assert CURRENT_EXTRACTION.get() == snapshot.task_id
        return "completed"

    fake_module = types.ModuleType("agent_app.application.services.memory_turns")
    fake_module.run_extraction = original
    for name in (
        "agent_app",
        "agent_app.application",
        "agent_app.application.services",
    ):
        monkeypatch.setitem(sys.modules, name, types.ModuleType(name))
    monkeypatch.setitem(
        sys.modules, "agent_app.application.services.memory_turns", fake_module
    )

    async def run():
        collector = TraceCollector()
        instrumentation = Instrumentation(collector)
        instrumentation.install_extraction()
        assert collector.active_extractions == 0
        try:
            snapshot = types.SimpleNamespace(task_id="task-bg", channel_id="chan-1")
            result = await fake_module.run_extraction(
                snapshot, object(), logger=logging.getLogger("x")
            )
            assert result == "completed"
            assert collector.active_extractions == 0
        finally:
            instrumentation.close()
        return collector

    collector = asyncio.run(run())
    event = collector.all_events()[0]
    assert event["kind"] == "extraction"
    assert event["task_id"] == "task-bg"
    assert event["outcome"] == "completed"
    assert event["duration_seconds"] >= 0
