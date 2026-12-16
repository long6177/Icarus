"""Offline tests for blind response generation and separate key."""

from __future__ import annotations

import json
from pathlib import Path

from eval_blind import generate_blind


def _write_group(run_dir: Path, group: str, replies: dict[int, str]):
    group_dir = run_dir / "groups" / group
    (group_dir / "turns").mkdir(parents=True, exist_ok=True)
    (group_dir / "evidence").mkdir(parents=True, exist_ok=True)
    (group_dir / "evidence" / "trace.jsonl").touch()
    lines = []
    for turn, reply in sorted(replies.items()):
        record = {
            "group": group,
            "turn": turn,
            "session_number": 1,
            "session_id": "s01",
            "task_id": f"task-{group}-{turn}",
            "user_input": f"问题{turn}",
            "final_reply": reply,
            "updates": {"file": f"groups/{group}/turns/turn-{turn:03d}.updates.json"},
            "trace": {"file": f"groups/{group}/evidence/trace.jsonl"},
            "model_requests": {"jsonl": f"groups/{group}/evidence/model_requests.jsonl"},
            "memory_requests": {"jsonl": f"groups/{group}/evidence/memory_http.jsonl"},
            "memory_snapshot": {"file": f"groups/{group}/evidence/memory_snapshots/turn-{turn:03d}.json"},
            "checks": {},
        }
        lines.append(json.dumps(record, ensure_ascii=False))
    (group_dir / "turns.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")


def test_blind_responses_are_shuffled_and_key_is_separate(tmp_path):
    run_dir = tmp_path / "run"
    _write_group(run_dir, "off", {1: "关闭组回答"})
    _write_group(run_dir, "legacy", {1: "旧版回答"})
    _write_group(run_dir, "current", {1: "新版回答"})

    summary = generate_blind(run_dir, seed=7)

    assert summary["turns"] == 1
    assert summary["response_count"] == 3
    rows = [
        json.loads(line)
        for line in (run_dir / "blind" / "responses.jsonl").read_text("utf-8").splitlines()
    ]
    assert len(rows) == 1
    assert [item["label"] for item in rows[0]["responses"]] == ["A", "B", "C"]
    replies = {item["reply"] for item in rows[0]["responses"]}
    assert replies == {"关闭组回答", "旧版回答", "新版回答"}
    text = (run_dir / "blind" / "responses.md").read_text("utf-8")
    for word in ("off", "legacy", "current"):
        assert word not in text
    assert "EV-001-A" in text
    key = json.loads((run_dir / "blind_key.json").read_text("utf-8"))
    mapping = key["turns"]["1"]
    assert {entry["group"] for entry in mapping.values()} == {"off", "legacy", "current"}
    assert mapping["A"]["evidence_ref"] == "EV-001-A"
    for entry in mapping.values():
        assert entry["evidence"]["turn_record"]
        assert entry["evidence"]["trace_file"]
    assert summary["missing"] == []


def test_blind_records_missing_groups_without_leaking_names(tmp_path):
    run_dir = tmp_path / "run"
    _write_group(run_dir, "off", {1: "唯一回答"})
    summary = generate_blind(run_dir)
    assert summary["turns"] == 1
    assert summary["response_count"] == 1
    assert summary["missing"] == [
        {"turn": 1, "available_groups_hidden": 1, "missing_groups_hidden": 2}
    ]
    text = (run_dir / "blind" / "responses.jsonl").read_text("utf-8")
    for word in ("off", "legacy", "current"):
        assert word not in text
