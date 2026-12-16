"""Generate blind per-turn response materials and an independent group mapping."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import random
from typing import Any


GROUPS = ("off", "legacy", "current")
LABELS = ("A", "B", "C")


def _read_turns(group_dir: Path) -> dict[int, dict[str, Any]]:
    path = group_dir / "turns.jsonl"
    result: dict[int, dict[str, Any]] = {}
    if not path.is_file():
        return result
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        record = json.loads(line)
        turn = record.get("turn")
        if isinstance(turn, int):
            result[turn] = record
    return result


def _sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _evidence_paths(group_dir: Path, record: dict[str, Any]) -> dict[str, Any]:
    turn = record["turn"]
    group = record.get("group")
    path = group_dir / "turns" / f"turn-{turn:03d}.json"
    result: dict[str, Any] = {
        "group": group,
        "session_id": record.get("session_id"),
        "task_id": record.get("task_id"),
        "turn_record": str(path),
        "updates_file": None,
        "trace_file": None,
        "model_requests_jsonl": None,
        "memory_http_jsonl": None,
        "memory_snapshot": None,
        "tool_record": None,
        "handoff_file": None,
    }
    def existing(value: Any) -> str | None:
        if not value:
            return None
        candidate = group_dir.parent.parent / str(value)
        return str(candidate) if candidate.is_file() else None

    updates = record.get("updates") or {}
    result["updates_file"] = existing(updates.get("file"))
    trace = record.get("trace") or {}
    result["trace_file"] = existing(trace.get("file"))
    if result["trace_file"]:
        result["trace_lines"] = [trace.get("line_start"), trace.get("line_end")]
    model_requests = record.get("model_requests") or {}
    result["model_requests_jsonl"] = existing(model_requests.get("jsonl"))
    memory_requests = record.get("memory_requests") or {}
    result["memory_http_jsonl"] = existing(memory_requests.get("jsonl"))
    result["memory_http_count"] = memory_requests.get("count", 0)
    if not result["memory_http_jsonl"]:
        result["memory_http_note"] = "no memory service requests recorded for this turn"
    snapshot = record.get("memory_snapshot") or {}
    result["memory_snapshot"] = existing(snapshot.get("file"))
    checks = record.get("checks") or {}
    if checks:
        tool_record = group_dir / "evidence" / "tool_records" / f"turn-{turn:03d}.json"
        if tool_record.is_file():
            result["tool_record"] = str(tool_record)
    if turn == 50:
        handoff = group_dir / "evidence" / "inventory_handoff.md"
        if handoff.is_file():
            result["handoff_file"] = str(handoff)
    return result


def generate_blind(run_dir: str | Path, *, seed: int = 20261216) -> dict[str, Any]:
    run_dir = Path(run_dir).resolve()
    blind_dir = run_dir / "blind"
    blind_dir.mkdir(parents=True, exist_ok=True)
    turns_by_group = {
        group: _read_turns(run_dir / "groups" / group) for group in GROUPS
    }
    all_turns = sorted({turn for records in turns_by_group.values() for turn in records})
    rng = random.Random(seed)
    responses: list[dict[str, Any]] = []
    key: dict[str, Any] = {
        "seed": seed,
        "note": "Group mapping is stored separately so scoring can be done blind.",
        "turns": {},
    }
    markdown_lines = [
        "# Icarus 记忆对比实验盲评回复",
        "",
        "每个轮次的三份完整回复已打乱组别并以 A/B/C 标注，组别映射保存在独立文件 `blind_key.json`。",
        "证据引用格式为 `EV-<轮次>-<标签>`，请在完成判分后再查映射。",
        "",
    ]
    missing: list[dict[str, Any]] = []
    for turn in all_turns:
        available = [
            group for group in GROUPS if turn in turns_by_group[group]
        ]
        if len(available) != len(GROUPS):
            missing.append({
                "turn": turn,
                "available_groups_hidden": len(available),
                "missing_groups_hidden": len(GROUPS) - len(available),
            })
        order = list(available)
        rng.shuffle(order)
        responses_for_turn = []
        key_turn: dict[str, Any] = {}
        user_input = None
        for label, group in zip(LABELS, order):
            record = turns_by_group[group][turn]
            if user_input is None:
                user_input = record.get("user_input")
            reply = record.get("final_reply")
            if not isinstance(reply, str):
                reply = None
            evidence_ref = f"EV-{turn:03d}-{label}"
            reply_hash = _sha256_text(reply) if reply is not None else None
            responses_for_turn.append({
                "label": label,
                "reply": reply,
                "evidence_ref": evidence_ref,
                "reply_sha256": reply_hash,
            })
            key_turn[label] = {
                "evidence_ref": evidence_ref,
                "group": group,
                "reply_sha256": reply_hash,
                "evidence": _evidence_paths(run_dir / "groups" / group, record),
            }
        entry = {
            "turn": turn,
            "session_number": next(
                (
                    turns_by_group[group][turn].get("session_number")
                    for group in available
                ),
                None,
            ),
            "user_input": user_input,
            "responses": responses_for_turn,
        }
        responses.append(entry)
        key["turns"][str(turn)] = key_turn
        markdown_lines.append(f"## 第 {turn} 轮")
        markdown_lines.append("")
        markdown_lines.append(f"用户原话：{user_input or ''}")
        markdown_lines.append("")
        for response in responses_for_turn:
            text = response["reply"]
            if text is None:
                text = "（该组未取得最终回复）"
            markdown_lines.append(
                f"### {response['label']}（{response['evidence_ref']}）"
            )
            markdown_lines.append("")
            markdown_lines.append(text)
            markdown_lines.append("")
    (blind_dir / "responses.jsonl").write_text(
        "\n".join(json.dumps(item, ensure_ascii=False) for item in responses)
        + ("\n" if responses else ""),
        encoding="utf-8",
    )
    (blind_dir / "responses.md").write_text(
        "\n".join(markdown_lines) + "\n", encoding="utf-8"
    )
    (blind_dir / "README.md").write_text(
        "\n".join([
            "# 盲评材料",
            "",
            "- `responses.md`：按轮并排展示打乱组别后的三份完整回复。",
            "- `responses.jsonl`：相同内容的机器可读版本。",
            "- 回复中的 `EV-<轮次>-<标签>` 是证据引用；真实组别与证据路径保存在运行目录的 `blind_key.json`（独立文件）。",
            "- 请先完成判分，再打开 `blind_key.json` 对回真实组别和取证材料。",
            "",
        ]),
        encoding="utf-8",
    )
    (run_dir / "blind_key.json").write_text(
        json.dumps(key, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    return {
        "run_dir": str(run_dir),
        "blind_dir": str(blind_dir),
        "turns": len(responses),
        "response_count": sum(len(item["responses"]) for item in responses),
        "missing": missing,
        "seed": seed,
        "files": [
            str(blind_dir / "responses.md"),
            str(blind_dir / "responses.jsonl"),
            str(blind_dir / "README.md"),
            str(run_dir / "blind_key.json"),
        ],
    }


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("run_dir")
    parser.add_argument("--seed", type=int, default=20261216)
    args = parser.parse_args(argv)
    summary = generate_blind(args.run_dir, seed=args.seed)
    print(json.dumps(summary, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
