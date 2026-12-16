"""Extract the nine conversations and fifty user utterances from review.md."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import re


class ScriptError(ValueError):
    """The evaluation script does not match the agreed shape."""


@dataclass(frozen=True)
class Turn:
    number: int
    text: str


@dataclass(frozen=True)
class Session:
    number: int
    title: str
    turns: tuple[Turn, ...]


_SESSION_RE = re.compile(r"^## 会话\s+(\d+)\s*(.*)$")
_TURN_RE = re.compile(r"^(\d{2})\.\s+(.*)$")


def parse_script(markdown: str) -> list[Session]:
    sessions: list[dict] = []
    current: dict | None = None
    for raw in markdown.splitlines():
        line = raw.rstrip("\r")
        match = _SESSION_RE.match(line)
        if match:
            current = {
                "number": int(match.group(1)),
                "title": match.group(2).strip(),
                "turns": [],
            }
            sessions.append(current)
            continue
        if current is None:
            continue
        match = _TURN_RE.match(line)
        if match:
            number = int(match.group(1))
            text = match.group(2).strip()
            if not text:
                raise ScriptError(f"turn {number} has no text")
            current["turns"].append(Turn(number, text))

    if len(sessions) != 9:
        raise ScriptError(f"expected 9 sessions, got {len(sessions)}")

    result: list[Session] = []
    numbers: list[int] = []
    for index, item in enumerate(sessions, start=1):
        if item["number"] != index:
            raise ScriptError("session numbers are not contiguous from 1 to 9")
        if not item["turns"]:
            raise ScriptError(f"session {index} has no turns")
        number = item["number"]
        numbers.extend(turn.number for turn in item["turns"])
        result.append(Session(number, item["title"], tuple(item["turns"])))

    if numbers != list(range(1, 51)):
        raise ScriptError("turn numbers are not contiguous from 1 to 50")
    return result


def load_script(path: str | Path) -> list[Session]:
    return parse_script(Path(path).read_text(encoding="utf-8"))
