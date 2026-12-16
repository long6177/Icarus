"""Offline driver tests with a fake SessionApi (no network, no model)."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime
import json
from pathlib import Path
import shutil
import types

import pytest

from eval_driver import GroupAborted, run_group
from eval_script import Session, Turn


SAMPLE_SOURCE = Path(__file__).resolve().parent / "samples"


def _prepare_workspace(path: Path) -> Path:
    path.mkdir(parents=True)
    for name in ("inspection_sample.tsv", "inventory_sample.tsv"):
        shutil.copyfile(SAMPLE_SOURCE / name, path / name)
    return path


class _NullInstrumentation:
    def close(self):
        pass


@dataclass
class _Accepted:
    task_id: str
    queue_position: int = 0


@dataclass
class _Status:
    task_id: str
    lifecycle: str
    workspace_key: str = "w"
    session_id: str = "s"
    queue_position: int | None = None
    run_id: str | None = "run-1"
    error_code: str | None = None
    updated_at: datetime | None = None


class _FakeRuntime:
    def __init__(self):
        self.memory_turns = types.SimpleNamespace(
            pending_extractions=0, _feedback={}
        )

    def snapshot(self):
        return types.SimpleNamespace(
            active_task_ids=(),
            queued_task_count=0,
            pending_event_count=0,
            pending_plugin_event_count=0,
            background_work_count=0,
        )


class _FakeApi:
    def __init__(
        self,
        *,
        fail_prompts: set[str] | None = None,
        handoff_on_turn: str | None = None,
        tool_prompts: dict[str, list[tuple[str, dict]]] | None = None,
        workspace: Path | None = None,
        write_on_fail: bool = False,
    ):
        self.fail_prompts = fail_prompts or set()
        self.handoff_on_turn = handoff_on_turn
        self.tool_prompts = tool_prompts or {}
        self.workspace = workspace
        self.write_on_fail = write_on_fail
        self.created_sessions: list[tuple[Path, str]] = []
        self.submits: list[tuple[Path, str, str]] = []
        self.tasks: dict[str, _Status] = {}
        self.prompt_by_task: dict[str, str] = {}
        self.history: dict[str, list[types.SimpleNamespace]] = {}
        self._entries: dict[tuple[str, str], types.SimpleNamespace] = {}
        self.updates = types.SimpleNamespace(flush=self._flush)
        self.started = False
        self.stopped = False
        self.counter = 0

    async def start(self):
        self.started = True

    async def stop(self):
        self.stopped = True

    async def _flush(self):
        return None

    async def create_session(self, workspace, session_id=None, **kwargs):
        session_id = session_id or f"generated-{len(self.created_sessions)}"
        self.created_sessions.append((Path(workspace), session_id))
        self._entries[("w", session_id)] = types.SimpleNamespace(runtime=_FakeRuntime())
        self.history.setdefault(session_id, [])
        return session_id

    async def submit(self, workspace, session_id, prompt, *, submission_id):
        self.counter += 1
        task_id = f"task-{self.counter}"
        self.submits.append((Path(workspace), session_id, prompt))
        self.prompt_by_task[task_id] = prompt
        failed = prompt in self.fail_prompts
        self.tasks[task_id] = _Status(
            task_id=task_id,
            lifecycle="failed" if failed else "completed",
            session_id=session_id,
        )
        updates = self.history.setdefault(session_id, [])
        seq = len(updates) + 1
        now = datetime.now(UTC)
        updates.append(
            types.SimpleNamespace(
                workspace_key="w",
                session_id=session_id,
                task_id=task_id,
                type="user.message",
                payload={"text": prompt},
                occurred_at=now,
                sequence=seq,
            )
        )
        seq += 1
        for call_id, (tool_name, arguments) in enumerate(
            self.tool_prompts.get(prompt, []), start=1
        ):
            updates.append(
                types.SimpleNamespace(
                    workspace_key="w",
                    session_id=session_id,
                    task_id=task_id,
                    type="tool.started",
                    payload={
                        "step": 1,
                        "call_id": f"call-{task_id}-{call_id}",
                        "tool_name": tool_name,
                        "arguments": arguments,
                    },
                    occurred_at=now,
                    sequence=seq,
                )
            )
            seq += 1
            updates.append(
                types.SimpleNamespace(
                    workspace_key="w",
                    session_id=session_id,
                    task_id=task_id,
                    type="tool.completed",
                    payload={
                        "step": 1,
                        "call_id": f"call-{task_id}-{call_id}",
                        "tool_name": tool_name,
                        "success": True,
                        "error": None,
                        "output_preview": "preview",
                        "preview_truncated": False,
                        "full_result_available": True,
                        "preview_error": None,
                    },
                    occurred_at=now,
                    sequence=seq,
                )
            )
            seq += 1
        if self.workspace is not None and self.handoff_on_turn == prompt:
            (self.workspace / "inventory_handoff.md").write_text(
                "handoff\n", encoding="utf-8"
            )
        if failed and self.write_on_fail and self.workspace is not None:
            (self.workspace / "partial_write.txt").write_text(
                "partial", encoding="utf-8"
            )
        updates.append(
            types.SimpleNamespace(
                workspace_key="w",
                session_id=session_id,
                task_id=task_id,
                type="assistant.message",
                payload={
                    "step": 1,
                    "text": f"reply:{prompt}",
                    "has_tool_calls": False,
                },
                occurred_at=now,
                sequence=seq,
            )
        )
        return _Accepted(task_id)

    def get_task_status(self, workspace, session_id, task_id):
        status = self.tasks.get(task_id)
        if status is None:
            raise KeyError(task_id)
        return status

    async def get_session_history(self, workspace, session_id, *, after_sequence=0):
        updates = self.history.get(session_id, [])
        fresh = [item for item in updates if (item.sequence or 0) > after_sequence]
        cursor = max((item.sequence or 0 for item in updates), default=0)
        return tuple(fresh), cursor


def _run(coro):
    return asyncio.run(coro)


def _fake_git(worktree: Path, evidence_dir: Path):
    return {
        "path": str(worktree),
        "branch": "test-branch",
        "head": "deadbeef",
        "status_porcelain": [],
        "local_diff_file": None,
        "local_diff_bytes": 0,
    }


def test_driver_switches_sessions_in_order_and_records_turns(tmp_path):
    run_dir = tmp_path / "run"
    workspace = _prepare_workspace(tmp_path / "workspace")
    api = _FakeApi(workspace=workspace)
    script = [
        Session(1, "一", (Turn(1, "第一句"), Turn(2, "第二句"))),
        Session(2, "二", (Turn(3, "第三句"),)),
    ]

    summary = _run(
        run_group(
            group="off",
            run_dir=run_dir,
            review_path=tmp_path / "unused.md",
            workspace=workspace,
            data_dir=run_dir / "groups" / "off" / "agent_data",
            api_factory=lambda data_dir: api,
            script=script,
            instrument_factory=lambda collector, group: _NullInstrumentation(),
            git_metadata_fn=_fake_git,
        )
    )

    assert summary["completed_turns"] == 3
    assert summary["total_turns"] == 3
    assert api.started and api.stopped
    assert [sid for _, sid in api.created_sessions] == ["s01", "s02"]
    assert [(sid, prompt) for _, sid, prompt in api.submits] == [
        ("s01", "第一句"),
        ("s01", "第二句"),
        ("s02", "第三句"),
    ]
    assert all(path == workspace for path, _, _ in api.submits)
    manifest = json.loads((run_dir / "groups" / "off" / "manifest.json").read_text("utf-8"))
    assert manifest["completed_turns"] == 3
    assert [s["session_id"] for s in manifest["sessions"]] == ["s01", "s02"]
    assert manifest["anomalies"] == []
    turns = [
        json.loads(line)
        for line in (run_dir / "groups" / "off" / "turns.jsonl").read_text("utf-8").splitlines()
    ]
    assert [item["turn"] for item in turns] == [1, 2, 3]
    assert [item["final_reply"] for item in turns] == [
        "reply:第一句",
        "reply:第二句",
        "reply:第三句",
    ]
    assert turns[0]["session_id"] == "s01" and turns[2]["session_id"] == "s02"
    assert turns[0]["task_status"]["lifecycle"] == "completed"
    assert (run_dir / "groups" / "off" / "turns" / "turn-001.json").is_file()


def test_driver_records_partial_state_and_stops_on_failure(tmp_path):
    run_dir = tmp_path / "run"
    workspace = _prepare_workspace(tmp_path / "workspace")
    fail_prompt = "失败句"
    api = _FakeApi(
        fail_prompts={fail_prompt},
        workspace=workspace,
        write_on_fail=True,
        tool_prompts={fail_prompt: [("read", {"path": "inspection_sample.tsv"})]},
    )
    script = [
        Session(1, "一", (Turn(1, "正常句"),)),
        Session(2, "二", (Turn(2, fail_prompt), Turn(3, "不应提交"))),
    ]

    with pytest.raises(GroupAborted):
        _run(
            run_group(
                group="off",
                run_dir=run_dir,
                review_path=tmp_path / "unused.md",
                workspace=workspace,
                data_dir=run_dir / "groups" / "off" / "agent_data",
                api_factory=lambda data_dir: api,
                script=script,
                instrument_factory=lambda collector, group: _NullInstrumentation(),
                git_metadata_fn=_fake_git,
            )
        )

    assert len(api.submits) == 2
    assert [sid for _, sid, _ in api.submits] == ["s01", "s02"]
    summary = json.loads(
        (run_dir / "groups" / "off" / "summary.json").read_text("utf-8")
    )
    assert summary["completed_turns"] == 1
    assert len(summary["anomalies"]) == 1
    assert summary["anomalies"][0]["turn"] == 2
    error = json.loads(
        (run_dir / "groups" / "off" / "evidence" / "errors" / "turn-002.json").read_text("utf-8")
    )
    assert error["turn"] == 2
    assert error["task_id"] == "task-2"
    assert error["tool_calls"][0]["tool_name"] == "read"
    assert any(
        item["name"] == "partial_write.txt"
        for item in error["workspace_after"]["files"]
    )
    assert error["memory_snapshot"]["group"] == "off"
    assert any(item["name"] == "partial_write.txt" for item in error["workspace_after"]["files"])


def test_driver_records_tool_evidence_and_archives_handoff(tmp_path):
    run_dir = tmp_path / "run"
    workspace = _prepare_workspace(tmp_path / "workspace")
    turn49 = "青屿交付检查"
    turn50 = "山雀交接"
    api = _FakeApi(
        workspace=workspace,
        handoff_on_turn=turn50,
        tool_prompts={
            turn49: [("read", {"path": "inspection_sample.tsv"})],
            turn50: [
                ("read", {"path": "inventory_sample.tsv"}),
                ("write", {"path": "inventory_handoff.md", "content": "差异"}),
            ],
        },
    )
    script = [
        Session(9, "九", (Turn(49, turn49), Turn(50, turn50))),
    ]

    summary = _run(
        run_group(
            group="off",
            run_dir=run_dir,
            review_path=tmp_path / "unused.md",
            workspace=workspace,
            data_dir=run_dir / "groups" / "off" / "agent_data",
            api_factory=lambda data_dir: api,
            script=script,
            instrument_factory=lambda collector, group: _NullInstrumentation(),
            git_metadata_fn=_fake_git,
        )
    )

    assert summary["completed_turns"] == 2
    assert summary["handoff_archived"] is True
    assert summary["anomalies"] == []
    base = run_dir / "groups" / "off" / "evidence"
    assert (base / "tool_records" / "turn-049.json").is_file()
    assert (base / "tool_records" / "turn-050.json").is_file()
    assert (base / "inventory_handoff.md").read_text("utf-8") == "handoff\n"
    turn49_record = json.loads(
        (run_dir / "groups" / "off" / "turns" / "turn-049.json").read_text("utf-8")
    )
    assert turn49_record["checks"]["sample_read"]["successful_read_recorded"] is True
    turn50_record = json.loads(
        (run_dir / "groups" / "off" / "turns" / "turn-050.json").read_text("utf-8")
    )
    assert turn50_record["checks"]["handoff"]["present"] is True
    assert turn50_record["checks"]["sample_read"]["successful_read_recorded"] is True
