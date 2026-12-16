"""Read-only memory-store snapshots and gateway evidence helpers."""

from __future__ import annotations

from datetime import UTC, datetime
import re
import subprocess
from typing import Any

import httpx

import stack
from eval_instrument import suppress_trace, utc_now


USER = "agent-comparison-1216"
AGENT = "icarus-eval"


def _client(*, headers: dict[str, str] | None = None, timeout: float = 15.0) -> httpx.Client:
    return httpx.Client(
        headers=headers or {},
        timeout=timeout,
        trust_env=False,
    )


def _legacy_memories() -> Any:
    env = stack.agent_env()
    headers = {"X-API-Key": env["ICARUS_MEM0_API_KEY"]}
    params = {
        "user_id": USER,
        "agent_id": AGENT,
        "show_expired": "true",
        "top_k": 1000,
    }
    with _client(headers=headers) as client:
        response = client.get(
            "http://127.0.0.1:18888/memories", params=params
        )
        response.raise_for_status()
        return response.json()


def _legacy_knowledge() -> Any:
    env = stack.agent_env()
    headers = {"Authorization": f"Bearer {env['ICARUS_OPENKB_API_TOKEN']}"}
    with _client(headers=headers) as client:
        response = client.post(
            "http://127.0.0.1:17566/api/v1/list", json={"kb": AGENT}
        )
        response.raise_for_status()
        return response.json()


def _legacy_relationship() -> Any:
    env = stack.agent_env()
    headers = {"Authorization": f"Bearer {env['RELA_MEM_API_TOKEN']}"}
    with _client(headers=headers) as client:
        persons_response = client.get(
            "http://127.0.0.1:18767/v1/persons",
            params={"query": "", "limit": 100},
        )
        persons_response.raise_for_status()
        persons_payload = persons_response.json()
        persons = persons_payload.get("items", [])
        profile_by_person: dict[str, Any] = {}
        for person in persons:
            person_id = person.get("person_id")
            if not isinstance(person_id, str) or not person_id:
                continue
            profile_response = client.get(
                f"http://127.0.0.1:18767/v1/persons/{person_id}/profile",
                params={"limit": 100},
            )
            if profile_response.status_code == 200:
                profile_by_person[person_id] = profile_response.json()
            else:
                profile_by_person[person_id] = {
                    "_status_code": profile_response.status_code,
                    "_body": profile_response.text[:2000],
                }
        circles_response = client.get(
            "http://127.0.0.1:18767/v1/circles", params={"limit": 100}
        )
        relations_response = client.get(
            "http://127.0.0.1:18767/v1/relations",
            params={"limit": 100, "include_incoming": "true"},
        )
        return {
            "persons": persons_payload,
            "profiles": profile_by_person,
            "circles": (
                circles_response.json()
                if circles_response.status_code == 200
                else {"_status_code": circles_response.status_code, "_body": circles_response.text[:2000]}
            ),
            "relations": (
                relations_response.json()
                if relations_response.status_code == 200
                else {"_status_code": relations_response.status_code, "_body": relations_response.text[:2000]}
            ),
        }


def _current_domain_list(path: str) -> dict[str, Any]:
    items: list[dict[str, Any]] = []
    total = 0
    page = 1
    with _client() as client:
        while page <= 100:
            response = client.get(
                f"http://127.0.0.1:18083/api/domain/{path}",
                params={"page": page, "limit": 100},
            )
            response.raise_for_status()
            envelope = response.json()
            if envelope.get("code") != 0:
                raise RuntimeError(f"icarus-mem {path} failed: {envelope.get('code')}")
            data = envelope.get("data") or {}
            batch = data.get("items") or []
            total = int(data.get("total") or 0)
            items.extend(batch)
            if len(items) >= total or not batch:
                break
            page += 1
    return {"items": items, "total": total}


def _current_channels() -> dict[str, Any]:
    with _client() as client:
        response = client.get("http://127.0.0.1:18083/api/domain/channels")
        response.raise_for_status()
        return response.json()


def _current_memory_details(memory_ids: list[str]) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    with _client() as client:
        for start in range(0, len(memory_ids), 100):
            batch = memory_ids[start:start + 100]
            response = client.post(
                "http://127.0.0.1:18083/api/app/memories/batch-get",
                json={
                    "ids": batch,
                    "include_archived": True,
                    "include_links": True,
                },
            )
            response.raise_for_status()
            envelope = response.json()
            if envelope.get("code") != 0:
                raise RuntimeError(
                    f"icarus-mem batch-get failed: {envelope.get('code')}"
                )
            data = envelope.get("data") or {}
            items.extend(data.get("items") or [])
    return items


def snapshot_memory(group: str) -> dict[str, Any]:
    """Read memory stores without mutating them; never raises for HTTP failures."""

    captured_at = utc_now()
    if group == "off":
        return {
            "captured_at": captured_at,
            "group": group,
            "ok": True,
            "available": False,
            "note": "memory plugins disabled; no memory service connected",
        }
    with suppress_trace():
        if group == "legacy":
            sections = {
                "mem0": _legacy_memories,
                "openkb": _legacy_knowledge,
                "rela_mem": _legacy_relationship,
            }
            result: dict[str, Any] = {
                "captured_at": captured_at,
                "group": group,
                "available": True,
                "sections": {},
                "errors": {},
            }
            for name, loader in sections.items():
                try:
                    result["sections"][name] = loader()
                except Exception as exc:
                    result["errors"][name] = f"{type(exc).__name__}: {exc}"
            result["ok"] = not result["errors"]
            return result
        if group == "current":
            result = {
                "captured_at": captured_at,
                "group": group,
                "available": True,
                "sections": {},
                "errors": {},
            }
            loaders = {
                "channels": _current_channels,
                "memories": lambda: _current_domain_list("memories"),
                "links": lambda: _current_domain_list("links"),
            }
            for name, loader in loaders.items():
                try:
                    result["sections"][name] = loader()
                except Exception as exc:
                    result["errors"][name] = f"{type(exc).__name__}: {exc}"
            memory_section = result["sections"].get("memories")
            if isinstance(memory_section, dict):
                ids = [
                    item.get("id")
                    for item in memory_section.get("items") or []
                    if isinstance(item, dict) and isinstance(item.get("id"), str)
                ]
                if ids:
                    try:
                        result["sections"]["memory_details"] = _current_memory_details(ids)
                    except Exception as exc:
                        result["errors"]["memory_details"] = (
                            f"{type(exc).__name__}: {exc}"
                        )
            result["ok"] = not result["errors"]
            return result
    raise ValueError(f"Unknown group: {group}")


def gateway_status(group: str) -> dict[str, Any] | None:
    if group == "off":
        return None
    try:
        return stack.control(group)
    except Exception as exc:
        return {"error": f"{type(exc).__name__}: {exc}"}


_LOG_LINE_RE = re.compile(r"^(\d{4}-\d{2}-\d{2}T[^\s]+Z)\s(.*)$")


def _parse_iso(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def gateway_logs_between(
    group: str, since: str, until: str
) -> dict[str, Any]:
    """Read gateway container stdout lines in the turn window."""

    if group == "off":
        return {"available": False, "note": "no memory gateway for off group"}
    container = stack.container(group, "embedding-proxy")
    try:
        completed = subprocess.run(
            [
                "docker",
                "logs",
                "--timestamps",
                "--since",
                since,
                "--until",
                until,
                container,
            ],
            capture_output=True,
            timeout=30,
        )
    except Exception as exc:
        return {
            "available": False,
            "error": f"{type(exc).__name__}: {exc}",
            "raw_lines": [],
        }
    text = (completed.stdout + completed.stderr).decode("utf-8", "replace")
    lines = []
    for raw in text.splitlines():
        match = _LOG_LINE_RE.match(raw)
        if match:
            lines.append({"timestamp": match.group(1), "message": match.group(2)})
        elif raw.strip():
            lines.append({"timestamp": None, "message": raw})
    status_ok = completed.returncode == 0
    calls = {"embedding_http": 0, "chat_http": 0}
    tokens = {"embedding": 0, "chat": 0}
    token_lines = {"embedding": 0, "chat": 0}
    errors = []
    for line in lines:
        message = line["message"]
        for kind in ("embedding", "chat"):
            if message == f"{kind} 200":
                calls[f"{kind}_http"] += 1
            elif message.startswith(f"{kind} ") and message[message.find(" ")+1:].isdigit():
                if message != f"{kind} 200":
                    errors.append(message)
            match = re.match(rf"^{kind} tokens (\d+)", message)
            if match:
                tokens[kind] += int(match.group(1))
                token_lines[kind] += 1
        if message.startswith("gateway error") or "error" in message.lower():
            if not any(message.startswith(f"{k}") for k in ("embedding", "chat")):
                errors.append(message)
    return {
        "available": status_ok,
        "container": container,
        "since": since,
        "until": until,
        "returncode": completed.returncode,
        "calls": calls,
        "tokens": tokens,
        "token_lines": token_lines,
        "errors": errors[:50],
        "raw_lines": lines,
        "error": None if status_ok else completed.stderr.decode("utf-8", "replace")[:2000],
    }
