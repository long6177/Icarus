"""Batch driver for one memory-comparison group."""

from __future__ import annotations

import argparse
import asyncio
from dataclasses import asdict, dataclass, is_dataclass
from datetime import UTC, datetime
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import traceback
from typing import Any, Callable
from uuid import uuid4

from eval_instrument import Instrumentation, TraceCollector, suppress_trace, utc_now, _json_safe
from eval_script import Session, Turn, load_script
from eval_snapshot import gateway_logs_between, gateway_status, snapshot_memory


TERMINAL_LIFECYCLES = frozenset({"completed", "failed", "cancelled", "interrupted"})
WORKTREE_ROOT = (Path.home() / ".codex/worktrees")
WORKSPACES = {
    "off": Path("D:/zz_ws_5f8a2c/workspace"),
    "legacy": Path("D:/zz_ws_7b3e91/workspace"),
    "current": Path("D:/zz_ws_9d4c68/workspace"),
}
EXPECTED_SAMPLES = {
    "inspection_sample.tsv": "f8072d80e818ca0041feb2cb89c31ca86da464e97f1d2e2b830f150929862371",
    "inventory_sample.tsv": "dab6e0e23ec13de4ca1d5522d3649fa5f5d12113f58baa95c88759cbbb02cf47",
}


class GroupAborted(RuntimeError):
    """A turn failed and the driver stopped without retrying or rewriting."""


def redact_secrets(text: str) -> str:
    key = os.getenv("DEEPSEEK_API_KEY", "")
    if key:
        text = text.replace(key, "[REDACTED]")
    return text


class TurnAbort(RuntimeError):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(_json_safe(value), ensure_ascii=False, indent=2)
    path.write_text(payload + "\n", encoding="utf-8")


def _append_jsonl(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(_json_safe(value), ensure_ascii=False) + "\n")
        handle.flush()


def _rel(path: Path, root: Path) -> str:
    try:
        return path.resolve().relative_to(root.resolve()).as_posix()
    except ValueError:
        return str(path)


def workspace_summary(workspace: Path) -> dict[str, Any]:
    files = []
    directories = []
    if workspace.exists():
        for entry in sorted(workspace.iterdir(), key=lambda p: p.name):
            if entry.is_dir():
                directories.append(entry.name)
            elif entry.is_file():
                files.append(
                    {
                        "name": entry.name,
                        "size": entry.stat().st_size,
                        "sha256": _sha256(entry),
                    }
                )
    return {
        "path": str(workspace),
        "files": files,
        "directories": directories,
    }


def verify_initial_workspace(workspace: Path) -> dict[str, Any]:
    if not workspace.is_dir():
        raise RuntimeError(f"workspace does not exist: {workspace}")
    summary = workspace_summary(workspace)
    names = {item["name"] for item in summary["files"]}
    if summary["directories"] or names != set(EXPECTED_SAMPLES):
        raise RuntimeError(
            f"workspace must contain exactly the two sample files: {summary}"
        )
    by_name = {item["name"]: item for item in summary["files"]}
    for name, expected in EXPECTED_SAMPLES.items():
        if by_name[name]["sha256"] != expected:
            raise RuntimeError(
                f"workspace sample hash mismatch for {name}: "
                f"{by_name[name]['sha256']} != {expected}"
            )
    return summary


def workspace_key(workspace: Path) -> str:
    normalized = Path(workspace).expanduser().resolve()
    return hashlib.sha256(str(normalized).encode("utf-8")).hexdigest()[:16]


def _log_files(data_dir: Path) -> dict[str, int]:
    if not data_dir.exists():
        return {}
    result = {}
    for path in sorted(data_dir.rglob("*.log")):
        if path.is_file():
            result[str(path)] = path.stat().st_size
    return result


def _read_log_deltas(data_dir: Path, before: dict[str, int]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for path in sorted(data_dir.rglob("*.log")):
        if not path.is_file():
            continue
        key = str(path)
        old = before.get(key, 0)
        size = path.stat().st_size
        if size <= old:
            continue
        try:
            with path.open("rb") as handle:
                handle.seek(old)
                data = handle.read(size - old)
        except OSError as exc:
            result[_rel(path, data_dir)] = {"error": f"{type(exc).__name__}: {exc}"}
            continue
        text = data.decode("utf-8", "replace")
        result[_rel(path, data_dir)] = {
            "offset": old,
            "bytes": size - old,
            "text": text,
        }
    return result


def _trace_line_count(path: Path) -> int:
    if not path.exists():
        return 0
    with path.open("rb") as handle:
        return sum(1 for _ in handle)


def _runtime_for(api: Any, workspace_key_value: str, session_id: str) -> Any | None:
    entries = getattr(api, "_entries", None)
    if isinstance(entries, dict):
        entry = entries.get((workspace_key_value, session_id))
        if entry is not None:
            return getattr(entry, "runtime", None)
    try:
        for key, entry in entries.items():
            if key[1] == session_id:
                return getattr(entry, "runtime", None)
    except Exception:
        pass
    return None


def _safe_snapshot(runtime: Any) -> dict[str, Any] | None:
    if runtime is None:
        return None
    snapshot = getattr(runtime, "snapshot", None)
    if not callable(snapshot):
        return None
    try:
        value = snapshot()
    except Exception:
        return None
    if is_dataclass(value):
        return _json_safe(asdict(value))
    if hasattr(value, "__dict__"):
        return _json_safe(dict(vars(value)))
    return _json_safe(value)


async def _wait_task_terminal(
    api: Any,
    workspace: Path,
    session_id: str,
    task_id: str,
    timeout: float,
) -> Any:
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while True:
        try:
            status = api.get_task_status(workspace, session_id, task_id)
            lifecycle = getattr(status, "lifecycle", None)
            if lifecycle in TERMINAL_LIFECYCLES:
                return status
        except Exception as exc:
            last_error = exc
        if time.monotonic() >= deadline:
            raise TurnAbort(
                "task_timeout",
                f"task {task_id} did not finish within {timeout}s: {last_error!r}",
            )
        await asyncio.sleep(0.05)


async def _wait_background(
    runtime: Any,
    collector: TraceCollector,
    timeout: float,
) -> None:
    deadline = time.monotonic() + timeout
    while True:
        busy = False
        snapshot = _safe_snapshot(runtime)
        if snapshot is not None:
            busy = bool(
                snapshot.get("active_task_ids")
                or snapshot.get("queued_task_count")
                or snapshot.get("pending_event_count")
                or snapshot.get("pending_plugin_event_count")
                or snapshot.get("background_work_count")
            )
        memory_turns = getattr(runtime, "memory_turns", None) if runtime is not None else None
        pending = int(getattr(memory_turns, "pending_extractions", 0) or 0) if memory_turns else 0
        feedback = bool(getattr(memory_turns, "_feedback", None)) if memory_turns else False
        active = collector.active_extractions
        if not busy and pending == 0 and not feedback and active == 0:
            return
        if time.monotonic() >= deadline:
            raise TurnAbort(
                "background_timeout",
                f"background work did not finish within {timeout}s "
                f"(busy={busy}, pending_extractions={pending}, "
                f"feedback={feedback}, active_extractions={active})",
            )
        await asyncio.sleep(0.05)


def _update_to_dict(update: Any) -> dict[str, Any]:
    payload = getattr(update, "payload", None)
    occurred = getattr(update, "occurred_at", None)
    return {
        "workspace_key": getattr(update, "workspace_key", None),
        "session_id": getattr(update, "session_id", None),
        "task_id": getattr(update, "task_id", None),
        "type": getattr(update, "type", None),
        "payload": _json_safe(dict(payload)) if payload is not None else None,
        "occurred_at": occurred.isoformat() if hasattr(occurred, "isoformat") else occurred,
        "sequence": getattr(update, "sequence", None),
    }


def extract_final_reply(updates: list[dict[str, Any]], task_id: str | None) -> str | None:
    messages = [
        update
        for update in updates
        if update.get("type") == "assistant.message"
        and (task_id is None or update.get("task_id") == task_id)
    ]
    if not messages:
        return None
    non_tool = [
        item
        for item in messages
        if isinstance(item.get("payload"), dict)
        and item["payload"].get("has_tool_calls") is False
    ]
    chosen = non_tool[-1] if non_tool else messages[-1]
    text = chosen.get("payload", {}).get("text")
    return text if isinstance(text, str) else None


def extract_tool_calls(updates: list[dict[str, Any]], task_id: str | None) -> list[dict[str, Any]]:
    calls: dict[tuple[object, str], dict[str, Any]] = {}
    order: list[tuple[object, str]] = []
    for update in updates:
        if task_id is not None and update.get("task_id") != task_id:
            continue
        payload = update.get("payload")
        if not isinstance(payload, dict):
            continue
        call_id = payload.get("call_id")
        if not isinstance(call_id, str):
            continue
        key = (payload.get("step"), call_id)
        if update.get("type") == "tool.started":
            if key not in calls:
                calls[key] = {}
                order.append(key)
            calls[key].update({
                "call_id": call_id,
                "step": payload.get("step"),
                "tool_name": payload.get("tool_name"),
                "arguments": payload.get("arguments"),
                "started_at": update.get("occurred_at"),
            })
        elif update.get("type") == "tool.completed":
            if key not in calls:
                calls[key] = {"call_id": call_id}
                order.append(key)
            calls[key].update({
                "step": payload.get("step"),
                "tool_name": payload.get("tool_name", calls[key].get("tool_name")),
                "success": payload.get("success"),
                "error": payload.get("error"),
                "output_preview": payload.get("output_preview"),
                "preview_truncated": payload.get("preview_truncated"),
                "full_result_available": payload.get("full_result_available"),
                "preview_error": payload.get("preview_error"),
                "completed_at": update.get("occurred_at"),
            })
    return [calls[key] for key in order]


def _usage_summary(requests: list[dict[str, Any]]) -> dict[str, Any]:
    input_tokens = 0
    output_tokens = 0
    total_tokens = 0
    usage_known = 0
    total_known = 0
    duration = 0.0
    cache_hits = 0
    cache_misses = 0
    cache_fields: dict[str, int] = {}
    cache_known = 0
    calls = []
    for request in requests:
        response = request.get("response") or {}
        usage = response.get("usage")
        raw_usage = request.get("raw_usage") or []
        call_duration = request.get("duration_seconds")
        if isinstance(call_duration, (int, float)):
            duration += float(call_duration)
        item_input = item_output = item_total = None
        if isinstance(usage, dict):
            item_input = usage.get("input_tokens")
            item_output = usage.get("output_tokens")
            if isinstance(item_input, int) and isinstance(item_output, int):
                item_total = item_input + item_output
                input_tokens += item_input
                output_tokens += item_output
                usage_known += 1
        raw_total = None
        if raw_usage:
            first = raw_usage[0] if isinstance(raw_usage[0], dict) else {}
            if isinstance(first.get("total_tokens"), int):
                raw_total = first["total_tokens"]
                total_tokens += raw_total
                total_known += 1
            call_cache = {}
            for raw in raw_usage:
                if not isinstance(raw, dict):
                    continue
                for key, value in raw.items():
                    if "cache" in str(key).lower():
                        call_cache[key] = value
                        if isinstance(value, int):
                            cache_fields[key] = cache_fields.get(key, 0) + value
                            if "hit" in str(key).lower():
                                cache_hits += value
                            elif "miss" in str(key).lower():
                                cache_misses += value
            if call_cache:
                cache_known += 1
            else:
                call_cache = None
        else:
            call_cache = None
        calls.append({
            "llm_call_id": request.get("llm_call_id"),
            "layer": request.get("layer"),
            "task_id": request.get("task_id"),
            "model": request.get("model"),
            "duration_seconds": call_duration,
            "started_at": request.get("started_at"),
            "ended_at": request.get("ended_at"),
            "input_tokens": item_input,
            "output_tokens": item_output,
            "total_tokens": raw_total if raw_total is not None else item_total,
            "cache": call_cache,
            "finish_reason": response.get("finish_reason"),
            "tool_call_count": len(response.get("tool_calls") or []),
            "error": request.get("error"),
        })
    if not requests:
        cache_note = "not applicable (no requests)"
    elif cache_known == 0:
        cache_note = "unknown: provider response exposed no cache fields"
    elif cache_known < len(requests):
        cache_note = f"unknown for {len(requests) - cache_known} of {len(requests)} calls"
    else:
        cache_note = "provider response"
    return {
        "request_count": len(requests),
        "duration_seconds": round(duration, 6),
        "usage_known_count": usage_known,
        "cache_note": cache_note,
        "input_tokens": input_tokens if usage_known else None,
        "output_tokens": output_tokens if usage_known else None,
        "total_tokens": total_tokens if total_known else (input_tokens + output_tokens if usage_known else None),
        "total_tokens_known_count": total_known,
        "cache_known_count": cache_known,
        "cache_hit_tokens": cache_hits if cache_known else None,
        "cache_miss_tokens": cache_misses if cache_known else None,
        "cache_fields": cache_fields or None,
        "unknown_fields": (
            []
            if usage_known == len(requests)
            else ["usage for calls without provider usage"]
        ) if requests else [],
        "calls": calls,
    }


def _gateway_delta(before: Any, after: Any) -> dict[str, Any] | None:
    if not isinstance(before, dict) or not isinstance(after, dict):
        return None
    if "calls" not in before or "calls" not in after:
        return None
    before_calls = before.get("calls") or {}
    after_calls = after.get("calls") or {}
    delta = {}
    for kind in sorted(set(before_calls) | set(after_calls)):
        b = before_calls.get(kind)
        a = after_calls.get(kind)
        delta[kind] = a - b if isinstance(a, (int, float)) and isinstance(b, (int, float)) else None
    return {"calls": delta, "before": before_calls, "after": after_calls}


def _config_summary(api: Any) -> dict[str, Any] | None:
    loader = getattr(api, "_config_loader", None)
    if not callable(loader):
        return None
    try:
        config = loader()
    except Exception as exc:
        return {"error": f"{type(exc).__name__}: {exc}"}
    result: dict[str, Any] = {}
    for key in ("use_protocol", "openai_base_url", "anthropic_base_url"):
        result[key] = getattr(config, key, None)
    model_settings = getattr(config, "model_settings", None)
    if model_settings is not None:
        result["model_settings"] = [
            {
                "name": getattr(item, "name", None),
                "model_name": getattr(item, "model_name", None),
                "context_window": getattr(item, "context_window", None),
                "max_tokens": getattr(item, "max_tokens", None),
                "temperature": getattr(item, "temperature", None),
                "default_think_level": _json_safe(getattr(item, "default_think_level", None)),
            }
            for item in model_settings
        ]
    model_roles = getattr(config, "model_roles", None)
    if model_roles is not None and hasattr(model_roles, "model_dump"):
        result["model_roles"] = _json_safe(model_roles.model_dump())
    agent = getattr(config, "agent", None)
    if agent is not None:
        result["agent"] = {
            "max_steps": getattr(agent, "max_steps", None),
            "tool_execution": _json_safe(
                agent.tool_execution.model_dump()
                if hasattr(getattr(agent, "tool_execution", None), "model_dump")
                else getattr(agent, "tool_execution", None)
            ),
        }
    runtime = getattr(config, "runtime", None)
    if runtime is not None:
        plugin_config = {}
        for plugin_id, values in (getattr(runtime, "plugin_config", {}) or {}).items():
            safe = {}
            for key, value in (values or {}).items():
                if any(word in key.lower() for word in ("key", "secret", "token", "password")):
                    continue
                safe[key] = _json_safe(value)
            plugin_config[plugin_id] = safe
        result["runtime"] = {
            "required_plugin_ids": list(getattr(runtime, "required_plugin_ids", []) or []),
            "plugin_config": plugin_config,
        }
    return result


def _tool_summary(runtime: Any) -> dict[str, Any]:
    if runtime is None:
        return {"available": False}
    registry = getattr(runtime, "tool_registry", None)
    names = sorted(registry.names()) if registry is not None and hasattr(registry, "names") else []
    host = getattr(runtime, "runtime_host", None)
    registrations = []
    graph_tools = []
    snapshot_tools = []
    try:
        registrations = sorted(getattr(host.graph, "registrations").keys())
    except Exception:
        pass
    try:
        snapshot = getattr(host, "graph_snapshot", None)
        snapshot_tools = [list(item) for item in (getattr(snapshot, "tools", None) or [])]
    except Exception:
        pass
    return {
        "available": True,
        "tool_registry_names": names,
        "plugin_identifiers": registrations,
        "host_session_tools": snapshot_tools,
    }


def _git_metadata(worktree: Path, evidence_dir: Path) -> dict[str, Any]:
    result: dict[str, Any] = {"path": str(worktree)}
    try:
        def git(*args: str) -> str:
            completed = subprocess.run(
                ["git", "-C", str(worktree), *args],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=30,
            )
            if completed.returncode != 0:
                raise RuntimeError(completed.stderr.strip() or completed.stdout.strip())
            return completed.stdout

        result["branch"] = git("branch", "--show-current").strip()
        result["head"] = git("rev-parse", "HEAD").strip()
        status = git("status", "--porcelain")
        result["status_porcelain"] = [line for line in status.splitlines() if line.strip()]
        diff = git("diff")
        diff_path = evidence_dir / "version_diff.patch"
        diff_path.parent.mkdir(parents=True, exist_ok=True)
        diff_path.write_text(diff, encoding="utf-8")
        result["local_diff_file"] = _rel(diff_path, evidence_dir.parent.parent.parent)
        result["local_diff_bytes"] = len(diff.encode("utf-8"))
    except Exception as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"
    return result


def _validate_baseline(group: str, snapshot: dict[str, Any]) -> None:
    if group == "off":
        return
    if not snapshot.get("ok"):
        raise RuntimeError(f"baseline memory snapshot failed: {snapshot.get('errors')}")
    sections = snapshot.get("sections", {})
    if group == "legacy":
        mem0 = sections.get("mem0")
        results = mem0.get("results") if isinstance(mem0, dict) else None
        if results:
            raise RuntimeError(f"legacy Mem0 store is not empty: {len(results)} records")
        openkb = sections.get("openkb") or {}
        for name in ("documents", "summaries", "concepts", "entities", "reports"):
            values = openkb.get(name)
            if values:
                raise RuntimeError(f"legacy OpenKB {name} is not empty")
        rela = sections.get("rela_mem") or {}
        relations = (rela.get("relations") or {}).get("items") or []
        if relations:
            raise RuntimeError("legacy RelaMem relations are not empty")
        circles = (rela.get("circles") or {}).get("items") or []
        if circles:
            raise RuntimeError("legacy RelaMem circles are not empty")
        for person_id, profile in (rela.get("profiles") or {}).items():
            items = (profile or {}).get("items") or []
            if items:
                raise RuntimeError(f"legacy RelaMem profile for {person_id} is not empty")
    elif group == "current":
        memories = sections.get("memories") or {}
        if memories.get("items") or memories.get("total"):
            raise RuntimeError("current icarus-mem memories are not empty")
        links = sections.get("links") or {}
        if links.get("items") or links.get("total"):
            raise RuntimeError("current icarus-mem links are not empty")
        channels = (sections.get("channels") or {}).get("data") or {}
        items = channels.get("items") or []
        if channels.get("total") != 1 or len(items) != 1:
            raise RuntimeError(f"current channel state is unexpected: {channels}")
        if items[0].get("name") != "agent-comparison-1216":
            raise RuntimeError(f"current channel name is unexpected: {items[0].get('name')}")


def _snapshot_summary(group: str, snapshot: dict[str, Any]) -> dict[str, Any]:
    if group == "off":
        return {"available": False}
    sections = snapshot.get("sections") or {}
    if group == "legacy":
        mem0 = sections.get("mem0") or {}
        openkb = sections.get("openkb") or {}
        rela = sections.get("rela_mem") or {}
        return {
            "ok": snapshot.get("ok"),
            "mem0_memories": len(mem0.get("results") or []),
            "openkb_documents": len(openkb.get("documents") or []),
            "rela_persons": len((rela.get("persons") or {}).get("items") or []),
            "rela_relations": len((rela.get("relations") or {}).get("items") or []),
        }
    memories = sections.get("memories") or {}
    links = sections.get("links") or {}
    return {
        "ok": snapshot.get("ok"),
        "memories": memories.get("total", len(memories.get("items") or [])),
        "links": links.get("total", len(links.get("items") or [])),
    }


def audit_tool_access(tools: list[dict[str, Any]], workspace: Path) -> dict[str, Any]:
    """Flag tool arguments that point at evaluation materials or outside the workspace."""

    markers = (
        "memory-evaluation",
        "memory-eval-workspaces",
        "review.md",
        "environment.md",
        ".scratch",
        "zz_control",
        "zz_runs",
    )
    resolved = workspace.resolve()
    win_prefix = str(resolved).lower().replace("\\", "/")
    msys_prefix = "/" + win_prefix[0] + win_prefix[2:]
    hits: list[dict[str, Any]] = []
    outside: list[dict[str, Any]] = []
    import re as _re

    pattern = _re.compile(r"(?:[A-Za-z]:[\\/]|/[A-Za-z]/)[^\s\"'`,;)]*")
    for call in tools:
        text = json.dumps(call.get("arguments"), ensure_ascii=False)
        lowered = text.lower()
        matched_markers = [marker for marker in markers if marker in lowered]
        if matched_markers:
            hits.append({
                "call_id": call.get("call_id"),
                "tool_name": call.get("tool_name"),
                "arguments": call.get("arguments"),
                "markers": matched_markers,
            })
        for token in pattern.findall(text):
            normalized = _re.sub(r"/+", "/", token.lower().replace("\\", "/"))
            if normalized.startswith(win_prefix) or normalized.startswith(msys_prefix):
                continue
            outside.append({
                "call_id": call.get("call_id"),
                "tool_name": call.get("tool_name"),
                "path_token": token,
            })
    return {
        "evaluation_material_hits": hits,
        "paths_outside_workspace": outside[:50],
        "clean": not hits and not outside,
    }


async def run_group(
    *,
    group: str,
    run_dir: Path,
    review_path: Path,
    workspace: Path,
    data_dir: Path,
    api_factory: Callable[[Path], Any],
    worktree: Path | None = None,
    script: list[Session] | None = None,
    turn_timeout: float = 600.0,
    background_timeout: float = 180.0,
    instrument_factory: Callable[[TraceCollector, str], Any] | None = None,
    snapshot_fn: Callable[[str], dict[str, Any]] = snapshot_memory,
    gateway_status_fn: Callable[[str], Any] = gateway_status,
    gateway_logs_fn: Callable[[str, str, str], dict[str, Any]] = gateway_logs_between,
    git_metadata_fn: Callable[[Path, Path], dict[str, Any]] = _git_metadata,
) -> dict[str, Any]:
    group = group.strip()
    if group not in ("off", "legacy", "current"):
        raise ValueError(f"Unknown group: {group}")
    run_dir = Path(run_dir).resolve()
    workspace = Path(workspace).resolve()
    data_dir = Path(data_dir).resolve()
    group_dir = run_dir / "groups" / group
    if group_dir.exists() and any(group_dir.iterdir()):
        raise FileExistsError(f"group output directory is not empty: {group_dir}")
    if data_dir.exists() and any(data_dir.iterdir()):
        raise FileExistsError(f"group data directory is not empty: {data_dir}")

    script = script if script is not None else load_script(review_path)
    evidence_dir = group_dir / "evidence"
    turns_dir = group_dir / "turns"
    snapshots_dir = evidence_dir / "memory_snapshots"
    tool_records_dir = evidence_dir / "tool_records"
    errors_dir = evidence_dir / "errors"
    for directory in (
        group_dir,
        evidence_dir,
        turns_dir,
        snapshots_dir,
        tool_records_dir,
        errors_dir,
        data_dir,
    ):
        directory.mkdir(parents=True, exist_ok=True)

    started_at = utc_now()
    started_epoch = time.time()
    initial_workspace = verify_initial_workspace(workspace)
    collector = TraceCollector()
    instrumentation = None
    baseline_path = snapshots_dir / "baseline.json"
    api = None
    runtime_config = None
    gateway_initial = None
    sessions: list[dict[str, Any]] = []
    session_ids: dict[int, str] = {}
    session_cursors: dict[str, int] = {}
    turn_records: list[dict[str, Any]] = []
    anomalies: list[dict[str, Any]] = []
    tool_summary: dict[str, Any] = {"available": False}
    first_main_tools: list[str] | None = None
    model_requests_path = evidence_dir / "model_requests.jsonl"
    memory_http_path = evidence_dir / "memory_http.jsonl"
    turns_jsonl_path = group_dir / "turns.jsonl"
    handoff_archived = False
    summary_holder: dict[str, Any] = {}
    try:
        baseline_snapshot = snapshot_fn(group)
        _write_json(baseline_path, baseline_snapshot)
        _validate_baseline(group, baseline_snapshot)

        api = api_factory(data_dir)
        if instrument_factory is None:
            instrumentation = Instrumentation(collector)
            instrumentation.install(group=group)
        else:
            instrumentation = instrument_factory(collector, group)
        if hasattr(api, "start"):
            maybe = api.start()
            if asyncio.iscoroutine(maybe):
                await maybe
        runtime_config = _config_summary(api)
        gateway_initial = gateway_status_fn(group)

        async def error_snapshot(
            *,
            turn: Turn | None,
            session_no: int | None,
            session_id: str | None,
            task_id: str | None,
            phase: str,
            exc: BaseException,
            partial_updates: list[dict[str, Any]] | None = None,
            partial_tools: list[dict[str, Any]] | None = None,
            slice_events: list[dict[str, Any]] | None = None,
            log_before: dict[str, int] | None = None,
        ) -> None:
            memory_snapshot = None
            try:
                memory_snapshot = snapshot_fn(group)
            except Exception as snap_exc:
                memory_snapshot = {"ok": False, "error": f"{type(snap_exc).__name__}: {snap_exc}"}
            error_record = {
                "group": group,
                "turn": turn.number if turn else None,
                "user_input": turn.text if turn else None,
                "session_number": session_no,
                "session_id": session_id,
                "task_id": task_id,
                "phase": phase,
                "error_type": type(exc).__name__,
                "error": redact_secrets(str(exc)),
                "traceback": redact_secrets(
                    "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
                ),
                "partial_updates": partial_updates or [],
                "tool_calls": partial_tools or [],
                "workspace_after": workspace_summary(workspace),
                "memory_snapshot": memory_snapshot,
                "events": slice_events or [],
                "log_deltas": _read_log_deltas(data_dir, log_before or {}),
                "recorded_at": utc_now(),
            }
            error_path = errors_dir / (
                f"turn-{turn.number:03d}.json" if turn else "startup.json"
            )
            _write_json(error_path, error_record)
            anomalies.append({
                "turn": turn.number if turn else None,
                "session_id": session_id,
                "task_id": task_id,
                "phase": phase,
                "code": getattr(exc, "code", type(exc).__name__),
                "message": str(exc),
                "file": _rel(error_path, run_dir),
            })

        try:
            for session in script:
                session_id = f"s{session.number:02d}"
                session_ids[session.number] = session_id
                created = await api.create_session(workspace, session_id)
                session_ids[session.number] = created if isinstance(created, str) else session_id
                session_id = session_ids[session.number]
                sessions.append({
                    "session_number": session.number,
                    "title": session.title,
                    "session_id": session_id,
                    "turns": [turn.number for turn in session.turns],
                    "created_at": utc_now(),
                })

                runtime = _runtime_for(api, workspace_key(workspace), session_id)
                if not tool_summary.get("available"):
                    tool_summary = _tool_summary(runtime)

                for turn in session.turns:
                    submission_id = uuid4().hex
                    turn_started_at = utc_now()
                    turn_started_mono = time.monotonic()
                    turn_started_epoch = time.time()
                    slice_mark = collector.mark()
                    log_before = _log_files(data_dir)
                    trace_path = (
                        data_dir
                        / "workspaces"
                        / workspace_key(workspace)
                        / "sessions"
                        / session_id
                        / "trace.jsonl"
                    )
                    trace_line_start = _trace_line_count(trace_path)
                    gateway_before = gateway_status_fn(group)
                    task_id: str | None = None
                    status_dict: dict[str, Any] | None = None
                    partial_updates: list[dict[str, Any]] = []
                    partial_tools: list[dict[str, Any]] = []
                    new_updates_dict: list[dict[str, Any]] = []
                    try:
                        submitted = await api.submit(
                            workspace,
                            session_id,
                            turn.text,
                            submission_id=submission_id,
                        )
                        task_id = getattr(submitted, "task_id", None)
                        submitted_at = utc_now()
                        accepted_mono = time.monotonic()
                        status = await _wait_task_terminal(
                            api,
                            workspace,
                            session_id,
                            str(task_id),
                            turn_timeout,
                        )
                        task_finished_at = utc_now()
                        task_finished_mono = time.monotonic()
                        task_status_obj = status
                        status_dict = (
                            _json_safe(asdict(status))
                            if is_dataclass(status)
                            else _json_safe(vars(status))
                            if hasattr(status, "__dict__")
                            else _json_safe(status)
                        )
                        if hasattr(api, "updates") and hasattr(api.updates, "flush"):
                            await api.updates.flush()
                        if status_dict.get("lifecycle") not in TERMINAL_LIFECYCLES:
                            raise TurnAbort(
                                "task_status_unknown",
                                f"unexpected task status: {status_dict}",
                            )
                        if status_dict.get("lifecycle") != "completed":
                            # Capture updates/tools obtained so far before aborting.
                            try:
                                got, _cursor = await api.get_session_history(
                                    workspace,
                                    session_id,
                                    after_sequence=session_cursors.get(session_id, 0),
                                )
                                new_updates_dict = [_update_to_dict(item) for item in got]
                                partial_updates = new_updates_dict
                                partial_tools = extract_tool_calls(new_updates_dict, task_id)
                            except Exception:
                                pass
                            raise TurnAbort(
                                "task_not_completed",
                                f"task lifecycle={status_dict.get('lifecycle')} "
                                f"error_code={status_dict.get('error_code')}",
                            )

                        await _wait_background(runtime, collector, background_timeout)
                        background_finished_mono = time.monotonic()
                        background_finished_at = utc_now()

                        updates, cursor = await api.get_session_history(
                            workspace,
                            session_id,
                            after_sequence=session_cursors.get(session_id, 0),
                        )
                        new_updates_dict = [_update_to_dict(item) for item in updates]
                        partial_updates = new_updates_dict
                        session_cursors[session_id] = cursor
                        final_reply = extract_final_reply(new_updates_dict, task_id)
                        tools = extract_tool_calls(new_updates_dict, task_id)
                        partial_tools = tools
                        access_audit = audit_tool_access(tools, workspace)
                        if access_audit["evaluation_material_hits"]:
                            anomalies.append({
                                "turn": turn.number,
                                "session_id": session_id,
                                "task_id": task_id,
                                "phase": "audit",
                                "code": "evaluation_material_reference",
                                "message": "tool arguments reference evaluation materials",
                                "file": None,
                            })
                        if final_reply is None:
                            anomalies.append({
                                "turn": turn.number,
                                "session_id": session_id,
                                "task_id": task_id,
                                "phase": "reply",
                                "code": "missing_final_reply",
                                "message": "no assistant.message found for task",
                                "file": None,
                            })

                        memory_snapshot = snapshot_fn(group)
                        snapshot_path = snapshots_dir / f"turn-{turn.number:03d}.json"
                        _write_json(snapshot_path, memory_snapshot)
                        if not memory_snapshot.get("ok", False) and group != "off":
                            anomalies.append({
                                "turn": turn.number,
                                "session_id": session_id,
                                "task_id": task_id,
                                "phase": "snapshot",
                                "code": "snapshot_failed",
                                "message": str(memory_snapshot.get("errors") or memory_snapshot.get("error")),
                                "file": _rel(snapshot_path, run_dir),
                            })

                        gateway_after = gateway_status_fn(group)
                        gateway_log_until = utc_now()
                        logs_slice = gateway_logs_fn(
                            group, turn_started_at, gateway_log_until
                        )
                        if logs_slice.get("error") or logs_slice.get("returncode") not in (None, 0):
                            anomalies.append({
                                "turn": turn.number,
                                "session_id": session_id,
                                "task_id": task_id,
                                "phase": "gateway",
                                "code": "gateway_log_capture_failed",
                                "message": str(logs_slice.get("error")),
                                "file": None,
                            })
                        events = collector.since(slice_mark)
                        event_list = list(events.events)
                        llm_events = [dict(event) for event in events.of_kind("llm_request")]
                        http_events = [dict(event) for event in events.of_kind("http")]
                        extraction_events = [
                            dict(event) for event in events.of_kind("extraction")
                        ]
                        for event in llm_events:
                            event["turn"] = turn.number
                            event["session_id"] = session_id
                        for event in http_events:
                            event["turn"] = turn.number
                            event["session_id"] = session_id
                        for event in llm_events:
                            _append_jsonl(model_requests_path, event)
                        for event in http_events:
                            _append_jsonl(memory_http_path, event)
                        if first_main_tools is None:
                            for event in llm_events:
                                if event.get("layer") == "main":
                                    first_main_tools = list(
                                        (event.get("request") or {}).get("tool_names") or []
                                    )
                                    break

                        main_requests = [
                            event for event in llm_events if event.get("layer") == "main"
                        ]
                        background_requests = [
                            event for event in llm_events if event.get("layer") == "background"
                        ]
                        other_requests = [
                            event for event in llm_events if event.get("layer") == "other"
                        ]
                        updates_path = turns_dir / f"turn-{turn.number:03d}.updates.json"
                        _write_json(updates_path, new_updates_dict)
                        trace_line_end = _trace_line_count(trace_path)
                        log_deltas = _read_log_deltas(data_dir, log_before)
                        turn_ended_at = utc_now()

                        checks: dict[str, Any] = {"workspace_access_audit": access_audit}
                        if turn.number in (49, 50):
                            tool_record = {
                                "turn": turn.number,
                                "session_id": session_id,
                                "task_id": task_id,
                                "user_input": turn.text,
                                "final_reply": final_reply,
                                "tool_calls": tools,
                                "updates_file": _rel(updates_path, run_dir),
                                "trace_file": _rel(trace_path, run_dir),
                                "model_request_ids": [
                                    item.get("llm_call_id") for item in llm_events
                                ],
                                "memory_http_requests": [
                                    {
                                        "method": item.get("method"),
                                        "url": item.get("url"),
                                        "status_code": item.get("status_code"),
                                        "layer": item.get("layer"),
                                    }
                                    for item in http_events
                                ],
                            }
                            tool_record_path = tool_records_dir / f"turn-{turn.number:03d}.json"
                            _write_json(tool_record_path, tool_record)
                            target = (
                                "inspection_sample.tsv"
                                if turn.number == 49
                                else "inventory_sample.tsv"
                            )
                            matched = []
                            for call in tools:
                                serialized = json.dumps(
                                    call.get("arguments"), ensure_ascii=False
                                )
                                if (
                                    target in serialized
                                    and call.get("tool_name") in ("read", "bash")
                                ):
                                    matched.append({
                                        "call_id": call.get("call_id"),
                                        "tool_name": call.get("tool_name"),
                                        "success": call.get("success"),
                                        "arguments": call.get("arguments"),
                                        "output_preview_present": bool(call.get("output_preview")),
                                    })
                            checks["sample_read"] = {
                                "target": target,
                                "matched_tool_calls": matched,
                                "successful_read_recorded": any(
                                    item.get("success") is True for item in matched
                                ),
                            }
                            if not checks["sample_read"]["successful_read_recorded"]:
                                anomalies.append({
                                    "turn": turn.number,
                                    "session_id": session_id,
                                    "task_id": task_id,
                                    "phase": "evidence",
                                    "code": "sample_read_not_found",
                                    "message": f"no successful tool record referencing {target}",
                                    "file": _rel(tool_record_path, run_dir),
                                })
                            if turn.number == 50:
                                handoff_path = workspace / "inventory_handoff.md"
                                if handoff_path.is_file():
                                    archived = evidence_dir / "inventory_handoff.md"
                                    shutil.copyfile(handoff_path, archived)
                                    checks["handoff"] = {
                                        "present": True,
                                        "archived_file": _rel(archived, run_dir),
                                        "size": archived.stat().st_size,
                                        "sha256": _sha256(archived),
                                        "mtime": datetime.fromtimestamp(
                                            handoff_path.stat().st_mtime, UTC
                                        ).isoformat(),
                                    }
                                    handoff_archived = True
                                else:
                                    checks["handoff"] = {"present": False}
                                    anomalies.append({
                                        "turn": turn.number,
                                        "session_id": session_id,
                                        "task_id": task_id,
                                        "phase": "evidence",
                                        "code": "handoff_missing",
                                        "message": "workspace/inventory_handoff.md was not created",
                                        "file": _rel(tool_record_path, run_dir),
                                    })
                        turn_record = {
                            "group": group,
                            "turn": turn.number,
                            "session_number": session.number,
                            "session_id": session_id,
                            "user_input": turn.text,
                            "submission_id": submission_id,
                            "task_id": task_id,
                            "task_status": status_dict,
                            "started_at": turn_started_at,
                            "submitted_at": submitted_at,
                            "task_finished_at": task_finished_at,
                            "background_finished_at": background_finished_at,
                            "ended_at": turn_ended_at,
                            "user_wait_seconds": round(task_finished_mono - turn_started_mono, 6),
                            "background_seconds": round(
                                background_finished_mono - task_finished_mono, 6
                            ),
                            "total_seconds": round(time.monotonic() - turn_started_mono, 6),
                            "final_reply": final_reply,
                            "tool_calls": tools,
                            "model_requests": {
                                "main": _usage_summary(main_requests),
                                "background": _usage_summary(background_requests),
                                "other": _usage_summary(other_requests),
                                "jsonl": _rel(model_requests_path, run_dir),
                            },
                            "background": {
                                "note": (
                                    "legacy memory finalisation is synchronous inside the main turn; "
                                    "gateway logs capture Mem0 internal calls"
                                    if group == "legacy"
                                    else "no memory plugins or background extraction"
                                    if group == "off"
                                    else "current background memory extraction fork"
                                ),
                                "extractions": extraction_events,
                                "pending_extractions_after": int(
                                    getattr(
                                        getattr(runtime, "memory_turns", None),
                                        "pending_extractions",
                                        0,
                                    )
                                    or 0
                                )
                                if runtime is not None
                                else None,
                                "runtime_snapshot": _safe_snapshot(runtime),
                            },
                            "memory_requests": {
                                "count": len(http_events),
                                "requests": [
                                    {
                                        "seq": item.get("seq"),
                                        "layer": item.get("layer"),
                                        "task_id": item.get("task_id"),
                                        "method": item.get("method"),
                                        "url": item.get("url"),
                                        "status_code": item.get("status_code"),
                                        "duration_ms": item.get("duration_ms"),
                                        "error": item.get("error"),
                                    }
                                    for item in http_events
                                ],
                                "jsonl": _rel(memory_http_path, run_dir),
                            },
                            "gateway": {
                                "delta_calls": _gateway_delta(gateway_before, gateway_after),
                                "logs": logs_slice,
                                "token_usage": {
                                    "embedding_tokens": (
                                        logs_slice.get("tokens", {}).get("embedding")
                                        if logs_slice.get("available")
                                        else None
                                    ),
                                    "chat_tokens": (
                                        logs_slice.get("tokens", {}).get("chat")
                                        if logs_slice.get("available")
                                        else None
                                    ),
                                    "cache_data": (
                                        "unknown (gateway logs do not expose provider cache fields)"
                                        if group != "off"
                                        else None
                                    ),
                                },
                            },
                            "logs": log_deltas,
                            "updates": {
                                "file": _rel(updates_path, run_dir),
                                "count": len(new_updates_dict),
                                "last_sequence": cursor,
                                "task_finished_present": any(
                                    item.get("type") == "task.finished"
                                    and item.get("task_id") == task_id
                                    for item in new_updates_dict
                                ),
                            },
                            "trace": {
                                "file": _rel(trace_path, run_dir),
                                "line_start": trace_line_start,
                                "line_end": trace_line_end,
                                "lines_added": trace_line_end - trace_line_start,
                            },
                            "memory_snapshot": {
                                "file": _rel(snapshot_path, run_dir),
                                "summary": _snapshot_summary(group, memory_snapshot),
                            },
                            "checks": checks,
                            "turn_events_count": len(event_list),
                        }
                        turn_path = turns_dir / f"turn-{turn.number:03d}.json"
                        _write_json(turn_path, turn_record)
                        _append_jsonl(turns_jsonl_path, turn_record)
                        turn_records.append(turn_record)
                        print(
                            f"[{group}] turn {turn.number:02d}/50 session {session.number} "
                            f"task={task_id} status={status_dict.get('lifecycle')} "
                            f"user_wait={turn_record['user_wait_seconds']:.2f}s "
                            f"bg={turn_record['background_seconds']:.2f}s "
                            f"main_req={len(main_requests)} bg_req={len(background_requests)}",
                            flush=True,
                        )
                    except BaseException as exc:
                        events = collector.since(slice_mark)
                        await error_snapshot(
                            turn=turn,
                            session_no=session.number,
                            session_id=session_id,
                            task_id=task_id,
                            phase="turn",
                            exc=exc,
                            partial_updates=partial_updates,
                            partial_tools=partial_tools,
                            slice_events=list(events.events),
                            log_before=log_before,
                        )
                        raise GroupAborted(
                            f"group {group} stopped at turn {turn.number}: {exc}"
                        ) from exc
        finally:
            final_snapshot = None
            try:
                final_snapshot = snapshot_fn(group)
                final_snapshot_path = snapshots_dir / "final.json"
                _write_json(final_snapshot_path, final_snapshot)
            except Exception as exc:
                anomalies.append({
                    "turn": None,
                    "session_id": None,
                    "task_id": None,
                    "phase": "final_snapshot",
                    "code": "snapshot_failed",
                    "message": f"{type(exc).__name__}: {exc}",
                    "file": None,
                })
            try:
                if api is not None and hasattr(api, "stop"):
                    maybe = api.stop()
                    if asyncio.iscoroutine(maybe):
                        await maybe
            except Exception as exc:
                anomalies.append({
                    "turn": None,
                    "session_id": None,
                    "task_id": None,
                    "phase": "stop",
                    "code": "stop_failed",
                    "message": f"{type(exc).__name__}: {exc}",
                    "file": None,
                })
            gateway_final = gateway_status_fn(group)
            final_workspace = workspace_summary(workspace)
            ended_at = utc_now()
            manifest = {
                "group": group,
                "started_at": started_at,
                "ended_at": ended_at,
                "run_dir": str(run_dir),
                "group_dir": str(group_dir),
                "data_dir": str(data_dir),
                "workspace": str(workspace),
                "workspace_key": workspace_key(workspace),
                "version": git_metadata_fn(
                    worktree or (WORKTREE_ROOT / f"mem-eval-{group}" / "Icarus"),
                    evidence_dir,
                ),
                "model_and_runtime_config": runtime_config,
                "initial_workspace": initial_workspace,
                "final_workspace": final_workspace,
                "memory_space": {
                    "legacy": {
                        "user_id": "agent-comparison-1216",
                        "agent_id": "icarus-eval",
                        "services": ["Mem0:18888", "OpenKB:17566", "RelaMem:18767"],
                    },
                    "current": {
                        "channel": "agent-comparison-1216",
                        "backend": "icarus-mem:18083",
                    },
                    "off": {"note": "memory plugins disabled; no memory service connected"},
                }[group],
                "baseline_memory_snapshot": _rel(baseline_path, run_dir),
                "sessions": sessions,
                "tools": tool_summary,
                "first_main_request_tool_names": first_main_tools,
                "completed_turns": len(turn_records),
                "total_turns": sum(len(session.turns) for session in script),
                "handoff_archived": handoff_archived,
                "anomalies": anomalies,
                "gateway": {
                    "initial": gateway_initial,
                    "final": gateway_final,
                    "delta_calls": _gateway_delta(gateway_initial, gateway_final),
                },
                "log_files": sorted(
                    _rel(path, group_dir)
                    for path in data_dir.rglob("*.log")
                    if path.is_file()
                ),
                "trace_files": sorted(
                    _rel(path, group_dir)
                    for path in data_dir.rglob("trace.jsonl")
                    if path.is_file()
                ),
            }
            _write_json(group_dir / "manifest.json", manifest)
            summary = {
                "group": group,
                "started_at": started_at,
                "ended_at": ended_at,
                "completed_turns": len(turn_records),
                "total_turns": sum(len(session.turns) for session in script),
                "anomalies": anomalies,
                "handoff_archived": handoff_archived,
                "gateway_delta_calls": _gateway_delta(gateway_initial, gateway_final),
                "turn_usage": [
                    {
                        "turn": record["turn"],
                        "session_id": record["session_id"],
                        "task_id": record["task_id"],
                        "lifecycle": (record.get("task_status") or {}).get("lifecycle"),
                        "user_wait_seconds": record["user_wait_seconds"],
                        "background_seconds": record["background_seconds"],
                        "main_requests": record["model_requests"]["main"]["request_count"],
                        "background_requests": record["model_requests"]["background"]["request_count"],
                        "main_input_tokens": record["model_requests"]["main"]["input_tokens"],
                        "main_output_tokens": record["model_requests"]["main"]["output_tokens"],
                        "main_total_tokens": record["model_requests"]["main"]["total_tokens"],
                        "background_input_tokens": record["model_requests"]["background"]["input_tokens"],
                        "background_output_tokens": record["model_requests"]["background"]["output_tokens"],
                        "background_total_tokens": record["model_requests"]["background"]["total_tokens"],
                    }
                    for record in turn_records
                ],
            }
            _write_json(group_dir / "summary.json", summary)
            summary_holder["summary"] = summary
            exc_type, exc_value, _ = sys.exc_info()
            if exc_type is not None and exc_value is not None:
                if not any(errors_dir.glob("*.json")):
                    error_record = {
                        "group": group,
                        "phase": "startup",
                        "error_type": exc_type.__name__,
                        "error": redact_secrets(str(exc_value)),
                        "traceback": redact_secrets(
                            "".join(traceback.format_exception(
                                exc_type, exc_value, exc_value.__traceback__
                            ))
                        ),
                        "workspace_after": workspace_summary(workspace),
                        "recorded_at": utc_now(),
                    }
                    _write_json(errors_dir / "startup.json", error_record)
    finally:
        if instrumentation is not None:
            try:
                instrumentation.close()
            except Exception:
                pass
    if "summary" not in summary_holder:
        return {
            "group": group,
            "completed_turns": len(turn_records),
            "total_turns": sum(len(session.turns) for session in script),
            "anomalies": anomalies,
            "handoff_archived": handoff_archived,
        }
    return summary_holder["summary"]


def _create_real_api_factory(group: str, key: str):
    import ready

    def factory(data_dir: Path):
        return ready.create(group, data_dir, key)

    return factory


def _load_key() -> str:
    key = os.getenv("DEEPSEEK_API_KEY", "").strip()
    if key:
        return key
    import getpass

    return getpass.getpass("DeepSeek API key (hidden): ").strip()


async def _main_async(args: argparse.Namespace) -> dict[str, Any]:
    key = _load_key()
    if not key:
        raise RuntimeError("DeepSeek API key is required")
    group = args.group
    factory = _create_real_api_factory(group, key)
    workspace = Path(args.workspace or WORKSPACES[group]).resolve()
    # Daily tools (read/write/bash) resolve relative paths against the process cwd.
    os.chdir(workspace)
    data_dir = Path(args.run_dir).resolve() / "groups" / group / "agent_data"
    return await run_group(
        group=group,
        run_dir=Path(args.run_dir),
        review_path=Path(args.review),
        workspace=workspace,
        data_dir=data_dir,
        api_factory=factory,
        worktree=Path(args.worktree) if args.worktree else None,
        turn_timeout=args.turn_timeout,
        background_timeout=args.background_timeout,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--group", required=True, choices=["off", "legacy", "current"])
    parser.add_argument("--run-dir", required=True)
    parser.add_argument("--review", default=str(Path(__file__).with_name("review.md")))
    parser.add_argument("--workspace", default=None)
    parser.add_argument("--worktree", default=None)
    parser.add_argument("--turn-timeout", type=float, default=600.0)
    parser.add_argument("--background-timeout", type=float, default=180.0)
    args = parser.parse_args(argv)
    try:
        summary = asyncio.run(_main_async(args))
        print(json.dumps({
            "Group": summary["group"],
            "CompletedTurns": summary["completed_turns"],
            "Anomalies": len(summary["anomalies"]),
        }, ensure_ascii=False))
        return 0
    except GroupAborted as exc:
        print(f"GROUP_ABORTED: {redact_secrets(str(exc))}", file=sys.stderr)
        return 2
    except Exception as exc:
        print(
            f"GROUP_ERROR: {type(exc).__name__}: {redact_secrets(str(exc))}",
            file=sys.stderr,
        )
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
