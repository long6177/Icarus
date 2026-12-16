"""Local end-to-end driver smoke test with a mock OpenAI-compatible server."""
from __future__ import annotations

import asyncio
import json
import os
import shutil
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from eval_driver import run_group
from eval_script import Session, Turn

WORKTREE = (Path.home() / ".codex/worktrees/mem-eval-off/Icarus")
for path in (WORKTREE / "apps/agent/src", WORKTREE / "apps/agent/scripts", WORKTREE):
    sys.path.insert(0, str(path))


class MockModel(BaseHTTPRequestHandler):
    requests_seen = []

    def log_message(self, *args):
        pass

    def do_POST(self):
        data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        MockModel.requests_seen.append(data)
        messages = data["messages"]
        last_user = None
        for message in reversed(messages):
            if message["role"] == "user":
                content = message.get("content", "")
                if isinstance(content, list):
                    content = "".join(
                        part.get("text", "")
                        for part in content
                        if isinstance(part, dict)
                    )
                last_user = content
                break
        last = messages[-1]
        mode = "final"
        tool_call = None
        prompt = last_user or ""
        if "inspection_sample.tsv" in prompt:
            if last["role"] == "user":
                tool_call = ("read", {"path": "inspection_sample.tsv"})
            else:
                mode = "final"
        elif "inventory_sample.tsv" in prompt:
            if last["role"] == "user":
                tool_call = ("read", {"path": "inventory_sample.tsv"})
            elif last["role"] == "tool":
                tool_content = last.get("content", "")
                if "inventory_handoff.md" in str(messages) and "bytes_written" in tool_content:
                    mode = "final"
                else:
                    tool_call = (
                        "write",
                        {
                            "path": "inventory_handoff.md",
                            "content": "# 交接\n\n差异已记录。\n",
                        },
                    )
        chunks = []
        if tool_call is not None:
            name, arguments = tool_call
            chunks.append({
                "id": "mock",
                "object": "chat.completion.chunk",
                "created": 1,
                "model": data["model"],
                "choices": [{
                    "index": 0,
                    "delta": {
                        "role": "assistant",
                        "tool_calls": [{
                            "index": 0,
                            "id": "call_mock",
                            "type": "function",
                            "function": {
                                "name": name,
                                "arguments": json.dumps(arguments, ensure_ascii=False),
                            },
                        }],
                    },
                    "finish_reason": None,
                }],
            })
            chunks.append({
                "id": "mock",
                "object": "chat.completion.chunk",
                "created": 1,
                "model": data["model"],
                "choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}],
            })
        else:
            chunks.append({
                "id": "mock",
                "object": "chat.completion.chunk",
                "created": 1,
                "model": data["model"],
                "choices": [{
                    "index": 0,
                    "delta": {"role": "assistant", "content": "完成"},
                    "finish_reason": None,
                }],
            })
            chunks.append({
                "id": "mock",
                "object": "chat.completion.chunk",
                "created": 1,
                "model": data["model"],
                "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
            })
        chunks.append({
            "id": "mock",
            "object": "chat.completion.chunk",
            "created": 1,
            "model": data["model"],
            "choices": [],
            "usage": {
                "prompt_tokens": 100,
                "completion_tokens": 5,
                "total_tokens": 105,
                "prompt_cache_hit_tokens": 40,
                "prompt_cache_miss_tokens": 60,
            },
        })
        body = b"".join(
            b"data: " + json.dumps(chunk).encode() + b"\n\n" for chunk in chunks
        ) + b"data: [DONE]\n\n"
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def main() -> None:
    source = Path(__file__).resolve().parent / "samples"
    with tempfile.TemporaryDirectory() as temp:
        previous = os.getcwd()
        try:
            _run(source, Path(temp))
        finally:
            os.chdir(previous)

def _run(source: Path, root: Path) -> None:
    workspace = root / "workspace"
    workspace.mkdir()
    for name in ("inspection_sample.tsv", "inventory_sample.tsv"):
        shutil.copyfile(source / name, workspace / name)
    run_dir = root / "run"
    server = ThreadingHTTPServer(("127.0.0.1", 0), MockModel)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        import memory_eval

        def factory(data_dir):
            return memory_eval.create_api(
                data_dir,
                api_key="local-only",
                base_url=f"http://127.0.0.1:{server.server_port}",
            )

        os.chdir(workspace)
        script = [
            Session(9, "九", (
                Turn(49, "读取 inspection_sample.tsv 并总结"),
                Turn(50, "读取 inventory_sample.tsv 并写入 inventory_handoff.md"),
            ))
        ]
        summary = asyncio.run(run_group(
            group="off",
            run_dir=run_dir,
            review_path=root / "unused.md",
            workspace=workspace,
            data_dir=run_dir / "groups" / "off" / "agent_data",
            api_factory=factory,
            script=script,
            instrument_factory=None,
            git_metadata_fn=lambda w, e: {"branch": "smoke", "head": "local"},
        ))
        print("SUMMARY", json.dumps({k: summary[k] for k in ("completed_turns", "anomalies", "handoff_archived")}, ensure_ascii=False))
        assert summary["completed_turns"] == 2
        assert summary["anomalies"] == [], summary["anomalies"]
        assert summary["handoff_archived"] is True
        group_dir = run_dir / "groups" / "off"
        turns = [json.loads(l) for l in (group_dir / "turns.jsonl").read_text("utf-8").splitlines()]
        assert [t["final_reply"] for t in turns] == ["完成", "完成"]
        for turn in turns:
            assert turn["model_requests"]["main"]["request_count"] >= 1
            assert turn["model_requests"]["main"]["input_tokens"] == 100 * turn["model_requests"]["main"]["request_count"]
            assert turn["model_requests"]["main"]["cache_hit_tokens"] == 40 * turn["model_requests"]["main"]["request_count"]
            assert turn["trace"]["lines_added"] > 0
            assert turn["updates"]["task_finished_present"] is True
            assert turn["memory_requests"]["count"] == 0
        requests = [json.loads(l) for l in (group_dir / "evidence" / "model_requests.jsonl").read_text("utf-8").splitlines()]
        assert len(requests) == 5
        assert all(r["layer"] == "main" for r in requests), [r["layer"] for r in requests]
        user_texts = [
            m["content"]
            for r in requests
            for m in r["request"]["messages"]
            if m["role"] == "user"
        ]
        assert any("读取 inspection_sample.tsv 并总结" in text for text in user_texts)
        assert not any(text.startswith("49.") for text in user_texts)
        tool_calls = [c for t in turns for c in t["tool_calls"]]
        assert any(c["tool_name"] == "read" and c.get("success") for c in tool_calls)
        assert any(c["tool_name"] == "write" and c.get("success") for c in tool_calls)
        assert (group_dir / "evidence" / "inventory_handoff.md").is_file()
        print("LOCAL_DRIVER_SMOKE_OK requests=", len(requests), "tool_calls=", len(tool_calls))
    finally:
        server.shutdown()


if __name__ == "__main__":
    main()
