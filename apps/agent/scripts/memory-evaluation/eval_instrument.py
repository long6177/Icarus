"""In-process, read-only observation of model and local memory requests.

The application worktrees stay untouched.  Instrumentation wraps public SDK /
HTTP boundaries inside the evaluation process and records bounded JSON events
for the batch driver.
"""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, is_dataclass
from datetime import UTC, datetime
import functools
import json
import threading
import time
from typing import Any, Callable
from uuid import uuid4

import httpx


MAX_STRING_CHARS = 20_000
MAX_EVENT_JSON_CHARS = 200_000
LOCAL_HOSTS = frozenset({"127.0.0.1", "localhost", "::1", "::ffff:127.0.0.1"})

CURRENT_EXTRACTION: ContextVar[str | None] = ContextVar(
    "icarus_eval_extraction_task", default=None
)
TRACE_SUPPRESSED: ContextVar[bool] = ContextVar(
    "icarus_eval_trace_suppressed", default=False
)
CURRENT_LLM_RECORD: ContextVar[dict[str, Any] | None] = ContextVar(
    "icarus_eval_llm_record", default=None
)


def utc_now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def _json_safe(value: Any, depth: int = 0) -> Any:
    if depth > 12:
        return "<depth-limit>"
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, str):
        if len(value) > MAX_STRING_CHARS:
            return value[:MAX_STRING_CHARS] + f"\n...[truncated {len(value) - MAX_STRING_CHARS} chars]"
        return value
    if isinstance(value, bytes):
        return _json_safe(value.decode("utf-8", "replace"), depth + 1)
    if isinstance(value, datetime):
        return value.isoformat()
    if is_dataclass(value):
        return _json_safe({k: v for k, v in value.__dict__.items()}, depth + 1)
    if isinstance(value, dict):
        return {
            str(key): _json_safe(item, depth + 1)
            for key, item in list(value.items())[:200]
        }
    if isinstance(value, (list, tuple, set)):
        return [_json_safe(item, depth + 1) for item in list(value)[:500]]
    if hasattr(value, "model_dump"):
        try:
            return _json_safe(value.model_dump(), depth + 1)
        except Exception:
            pass
    return _json_safe(str(value), depth + 1)


def _cap_event(event: dict[str, Any]) -> dict[str, Any]:
    try:
        encoded = json.dumps(event, ensure_ascii=False, allow_nan=False)
    except (TypeError, ValueError):
        return {
            "kind": event.get("kind"),
            "seq": event.get("seq"),
            "recorded_at": event.get("recorded_at"),
            "_unserializable": True,
        }
    if len(encoded) <= MAX_EVENT_JSON_CHARS:
        return event
    preview = encoded[:MAX_EVENT_JSON_CHARS]
    return {
        "kind": event.get("kind"),
        "seq": event.get("seq"),
        "recorded_at": event.get("recorded_at"),
        "_serialized_truncated": True,
        "_original_json_chars": len(encoded),
        "_preview": preview,
    }


@dataclass(frozen=True)
class EventSlice:
    start: int
    end: int
    events: tuple[dict[str, Any], ...]

    def of_kind(self, kind: str) -> list[dict[str, Any]]:
        return [event for event in self.events if event.get("kind") == kind]


class TraceCollector:
    """Thread-safe append-only event collector for one group process."""

    def __init__(self, *, hook_getter: Callable[[], Any] | None = None) -> None:
        self._events: list[dict[str, Any]] = []
        self._seq = 0
        self._lock = threading.Lock()
        self._active_extractions: set[str] = set()
        self._extraction_events: dict[str, dict[str, Any]] = {}
        self.hook_getter = hook_getter

    def append(self, kind: str, data: dict[str, Any]) -> dict[str, Any]:
        now_mono = time.perf_counter()
        with self._lock:
            self._seq += 1
            event = {
                "seq": self._seq,
                "kind": kind,
                "recorded_at": utc_now(),
                "recorded_epoch": time.time(),
                "monotonic": now_mono,
                **data,
            }
            event = _cap_event(_json_safe(event))
            self._events.append(event)
            return event

    def mark(self) -> int:
        with self._lock:
            return len(self._events)

    def since(self, mark: int) -> EventSlice:
        with self._lock:
            end = len(self._events)
            return EventSlice(mark, end, tuple(self._events[mark:end]))

    @property
    def active_extractions(self) -> int:
        with self._lock:
            return len(self._active_extractions)

    def begin_extraction(self, task_id: str | None) -> str | None:
        if not task_id:
            return None
        with self._lock:
            self._active_extractions.add(task_id)
            event = {"task_id": task_id}
            self._extraction_events[task_id] = event
            return task_id

    def finish_extraction(
        self, task_id: str | None, event_data: dict[str, Any]
    ) -> dict[str, Any]:
        if task_id:
            with self._lock:
                self._active_extractions.discard(task_id)
        return self.append("extraction", event_data)

    def all_events(self) -> list[dict[str, Any]]:
        with self._lock:
            return list(self._events)

    def classify_source(self) -> tuple[str, str | None, str | None]:
        extraction_task = CURRENT_EXTRACTION.get()
        if extraction_task is not None:
            return "background", extraction_task, None
        context = None
        try:
            if self.hook_getter is not None:
                context = self.hook_getter()
            else:
                from icarus.core.hooks.hook_context import get_hook_context

                context = get_hook_context()
        except Exception:
            context = None
        if context is not None:
            data = getattr(context, "data", {}) or {}
            task_id = data.get("task_id")
            if task_id:
                return "main", str(task_id), getattr(context, "run_id", None)
        return "other", None, None


@contextmanager
def suppress_trace():
    token = TRACE_SUPPRESSED.set(True)
    try:
        yield
    finally:
        TRACE_SUPPRESSED.reset(token)


def _safe_url(request: httpx.Request) -> str:
    url = request.url
    return f"{url.scheme}://{url.host}:{url.port or (443 if url.scheme == 'https' else 80)}{url.raw_path.decode('ascii', 'replace')}"


def _request_body(request: httpx.Request) -> Any:
    try:
        content = request.content
    except Exception as exc:
        return {"_unavailable": type(exc).__name__}
    if not content:
        return None
    if len(content) > MAX_STRING_CHARS * 4:
        return {"_bytes": len(content), "_preview": content[:2000].decode("utf-8", "replace")}
    text = content.decode("utf-8", "replace")
    try:
        return json.loads(text)
    except ValueError:
        content_type = request.headers.get("content-type", "")
        if content_type.startswith("multipart/form-data"):
            return {"_multipart_bytes": len(content)}
        return text


def _response_body(response: httpx.Response) -> Any:
    try:
        content = response.read()
    except Exception as exc:
        return {"_unavailable": type(exc).__name__}
    if not content:
        return None
    if len(content) > MAX_STRING_CHARS * 4:
        return {"_bytes": len(content), "_preview": content[:2000].decode("utf-8", "replace")}
    text = content.decode("utf-8", "replace")
    try:
        return json.loads(text)
    except ValueError:
        return text


def _http_event(
    collector: TraceCollector,
    *,
    request: httpx.Request,
    duration_ms: float,
    status_code: int | None,
    response_body: Any,
    error: str | None,
) -> None:
    layer, task_id, _ = collector.classify_source()
    collector.append(
        "http",
        {
            "layer": layer,
            "task_id": task_id,
            "method": request.method,
            "url": _safe_url(request),
            "request": _request_body(request),
            "status_code": status_code,
            "response": response_body,
            "duration_ms": round(duration_ms, 3),
            "error": error,
        },
    )


def _should_trace(request: httpx.Request) -> bool:
    if TRACE_SUPPRESSED.get():
        return False
    try:
        return request.url.host in LOCAL_HOSTS
    except Exception:
        return False


class Instrumentation:
    """Install and later restore boundary observation patches."""

    def __init__(self, collector: TraceCollector) -> None:
        self.collector = collector
        self._restores: list[Callable[[], None]] = []
        self._installed = False

    @property
    def installed(self) -> bool:
        return self._installed

    def install(self, *, group: str) -> None:
        if self._installed:
            raise RuntimeError("Instrumentation already installed")
        self.install_http()
        self.install_model()
        if group == "current":
            self.install_extraction()
        self._installed = True

    def close(self) -> None:
        while self._restores:
            restore = self._restores.pop()
            try:
                restore()
            except Exception:
                pass
        self._installed = False

    def __enter__(self) -> "Instrumentation":
        return self

    def __exit__(self, *args) -> None:
        self.close()

    def _patch_attr(self, owner: Any, name: str, replacement: Any) -> None:
        had_own = name in getattr(owner, "__dict__", {})
        old = getattr(owner, name, None)

        def restore() -> None:
            if had_own:
                setattr(owner, name, old)
            else:
                try:
                    delattr(owner, name)
                except AttributeError:
                    pass

        setattr(owner, name, replacement)
        self._restores.append(restore)

    def install_http(self) -> None:
        collector = self.collector
        original_async = httpx.AsyncClient.send
        original_sync = httpx.Client.send

        @functools.wraps(original_async)
        async def traced_async_send(self, request, *args, **kwargs):
            if not _should_trace(request):
                return await original_async(self, request, *args, **kwargs)
            started = time.perf_counter()
            stream = bool(kwargs.get("stream", False))
            try:
                response = await original_async(self, request, *args, **kwargs)
            except BaseException as exc:
                _http_event(
                    collector,
                    request=request,
                    duration_ms=(time.perf_counter() - started) * 1000,
                    status_code=None,
                    response_body=None,
                    error=f"{type(exc).__name__}: {exc}",
                )
                raise
            body = "stream_not_read" if stream else _response_body(response)
            _http_event(
                collector,
                request=request,
                duration_ms=(time.perf_counter() - started) * 1000,
                status_code=response.status_code,
                response_body=body,
                error=None,
            )
            return response

        @functools.wraps(original_sync)
        def traced_sync_send(self, request, *args, **kwargs):
            if not _should_trace(request):
                return original_sync(self, request, *args, **kwargs)
            started = time.perf_counter()
            stream = bool(kwargs.get("stream", False))
            try:
                response = original_sync(self, request, *args, **kwargs)
            except BaseException as exc:
                _http_event(
                    collector,
                    request=request,
                    duration_ms=(time.perf_counter() - started) * 1000,
                    status_code=None,
                    response_body=None,
                    error=f"{type(exc).__name__}: {exc}",
                )
                raise
            body = "stream_not_read" if stream else _response_body(response)
            _http_event(
                collector,
                request=request,
                duration_ms=(time.perf_counter() - started) * 1000,
                status_code=response.status_code,
                response_body=body,
                error=None,
            )
            return response

        self._patch_attr(httpx.AsyncClient, "send", traced_async_send)
        self._patch_attr(httpx.Client, "send", traced_sync_send)

    def install_model(self) -> None:
        try:
            from agent_app.model_provider.impl.openai_llm import OpenAILLM
        except Exception:
            return
        self.patch_model_class(OpenAILLM)

    def install_extraction(self) -> None:
        try:
            import agent_app.application.services.memory_turns as memory_turns
        except Exception:
            return
        original = getattr(memory_turns, "run_extraction", None)
        if original is None:
            return
        collector = self.collector

        @functools.wraps(original)
        async def wrapped(*args, **kwargs):
            snapshot = args[0] if args else kwargs.get("snapshot")
            task_id = getattr(snapshot, "task_id", None)
            channel_id = getattr(snapshot, "channel_id", None)
            collector.begin_extraction(task_id)
            token = CURRENT_EXTRACTION.set(task_id)
            started_at = utc_now()
            started = time.perf_counter()
            outcome: str | None = None
            error: str | None = None
            try:
                result = await original(*args, **kwargs)
                outcome = str(result)
                return result
            except BaseException as exc:
                error = f"{type(exc).__name__}: {exc}"
                raise
            finally:
                collector.finish_extraction(
                    task_id,
                    {
                        "task_id": task_id,
                        "channel_id": str(channel_id) if channel_id is not None else None,
                        "started_at": started_at,
                        "ended_at": utc_now(),
                        "duration_seconds": round(time.perf_counter() - started, 6),
                        "outcome": outcome,
                        "error": error,
                    },
                )
                CURRENT_EXTRACTION.reset(token)

        self._patch_attr(memory_turns, "run_extraction", wrapped)

    def patch_model_class(self, cls: type) -> None:
        instrument = self
        collector = self.collector
        original_convert = getattr(cls, "_convert_usage", None)
        if original_convert is not None:
            @functools.wraps(original_convert)
            def convert_usage(usage):
                record = CURRENT_LLM_RECORD.get()
                if record is not None and usage is not None:
                    try:
                        raw = usage.model_dump() if hasattr(usage, "model_dump") else usage
                        record.setdefault("raw_usage", []).append(_json_safe(raw))
                    except Exception:
                        pass
                return original_convert(usage)

            self._patch_attr(cls, "_convert_usage", staticmethod(convert_usage))

        original_astream = getattr(cls, "astream", None)
        if original_astream is not None:
            @functools.wraps(original_astream)
            async def astream(self, messages, tools=None):
                record = instrument._new_llm_record(self, "astream", messages, tools)
                token = CURRENT_LLM_RECORD.set(record)
                response = record["response"]
                try:
                    async for chunk in original_astream(self, messages, tools):
                        if getattr(chunk, "text_delta", ""):
                            response["text"] += chunk.text_delta
                        if getattr(chunk, "reasoning_delta", ""):
                            response["reasoning"] += chunk.reasoning_delta
                        for call in getattr(chunk, "tool_calls", []) or []:
                            response["tool_calls"].append(_json_safe(call))
                        usage = getattr(chunk, "usage", None)
                        if usage is not None:
                            response["usage"] = _json_safe(usage)
                        finish = getattr(chunk, "finish_reason", None)
                        if finish is not None:
                            response["finish_reason"] = _json_safe(finish)
                        yield chunk
                except BaseException as exc:
                    record["error"] = f"{type(exc).__name__}: {exc}"
                    raise
                finally:
                    record["duration_seconds"] = round(
                        time.perf_counter() - record.pop("_started_perf"), 6
                    )
                    record["ended_at"] = utc_now()
                    CURRENT_LLM_RECORD.reset(token)
                    collector.append("llm_request", record)

            self._patch_attr(cls, "astream", astream)

        original_ainvoke = getattr(cls, "ainvoke", None)
        if original_ainvoke is not None:
            @functools.wraps(original_ainvoke)
            async def ainvoke(self, messages, tools=None):
                record = instrument._new_llm_record(self, "ainvoke", messages, tools)
                token = CURRENT_LLM_RECORD.set(record)
                try:
                    response = await original_ainvoke(self, messages, tools)
                    record["response"] = {
                        "text": "".join(
                            getattr(part, "text", "")
                            for part in getattr(response.message, "content", []) or []
                        ),
                        "reasoning": getattr(response, "reasoning", None) or "",
                        "tool_calls": _json_safe(
                            getattr(response.message, "tool_calls", []) or []
                        ),
                        "usage": _json_safe(getattr(response, "usage", None)),
                        "finish_reason": _json_safe(
                            getattr(response, "finish_reason", None)
                        ),
                    }
                    return response
                except BaseException as exc:
                    record["error"] = f"{type(exc).__name__}: {exc}"
                    raise
                finally:
                    record["duration_seconds"] = round(
                        time.perf_counter() - record.pop("_started_perf"), 6
                    )
                    record["ended_at"] = utc_now()
                    CURRENT_LLM_RECORD.reset(token)
                    collector.append("llm_request", record)

            self._patch_attr(cls, "ainvoke", ainvoke)

    def _new_llm_record(
        self,
        llm: Any,
        call_kind: str,
        messages: Any,
        tools: Any,
    ) -> dict[str, Any]:
        layer, task_id, run_id = self.collector.classify_source()
        serialized_messages = []
        for message in messages or []:
            content = "".join(
                getattr(part, "text", "")
                for part in getattr(message, "content", []) or []
                if hasattr(part, "text")
            )
            serialized_messages.append(
                {
                    "role": getattr(message, "role", None),
                    "content": content,
                    "tool_call_id": getattr(message, "tool_call_id", None),
                    "tool_calls": _json_safe(
                        getattr(message, "tool_calls", []) or []
                    ),
                }
            )
        tool_names = [
            getattr(tool, "name", None)
            for tool in (tools or [])
            if getattr(tool, "name", None)
        ]
        base_url = getattr(
            getattr(llm, "_async_client", None), "base_url", None
        )
        return {
            "llm_call_id": uuid4().hex,
            "layer": layer,
            "task_id": task_id,
            "run_id": run_id,
            "call_kind": call_kind,
            "model": getattr(llm, "model_name", None),
            "base_url": str(base_url) if base_url is not None else None,
            "max_tokens": getattr(llm, "max_tokens", None),
            "temperature": getattr(llm, "temperature", None),
            "reasoning_effort": _json_safe(getattr(llm, "reasoning_effort", None)),
            "request": {
                "messages": serialized_messages,
                "tool_names": tool_names,
            },
            "response": {
                "text": "",
                "reasoning": "",
                "tool_calls": [],
                "usage": None,
                "finish_reason": None,
            },
            "raw_usage": [],
            "started_at": utc_now(),
            "ended_at": None,
            "duration_seconds": None,
            "_started_perf": time.perf_counter(),
        }
