"""Preflight and sequential group orchestration for the formal evaluation."""

from __future__ import annotations

import argparse
from datetime import UTC, datetime
import getpass
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from typing import Any

import stack
from eval_blind import generate_blind
from eval_driver import WORKSPACES, WORKTREE_ROOT, redact_secrets, verify_initial_workspace
from eval_script import load_script


SCRATCH = Path(__file__).resolve().parent
GROUPS = ("off", "legacy", "current")
CONTAINERS = {
    "off": [],
    "legacy": ["postgres", "graph", "embedding-proxy", "mem0", "openkb", "rela-mem"],
    "current": ["postgres", "graph", "embedding-proxy", "icarus-mem"],
}


def _utc_now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def _write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )


def _git_summary(worktree: Path) -> dict[str, Any]:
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
        result["status_porcelain"] = [
            line for line in git("status", "--porcelain").splitlines() if line.strip()
        ]
        result["diff_stat"] = git("diff", "--stat").strip()
    except Exception as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"
    return result


def _check_containers(group: str) -> dict[str, Any]:
    summary: dict[str, Any] = {}
    for service in CONTAINERS[group]:
        name = f"icarus-eval-{group}-{service}-1"
        completed = subprocess.run(
            ["docker", "inspect", "--format", "{{json .State}}", name],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=30,
        )
        if completed.returncode != 0:
            summary[name] = {
                "error": completed.stderr.strip() or "docker inspect failed",
            }
            continue
        try:
            state = json.loads(completed.stdout)
        except ValueError:
            state = {"_raw": completed.stdout[:500]}
        summary[name] = {
            "status": state.get("Status"),
            "running": state.get("Running"),
            "health": (state.get("Health") or {}).get("Status"),
            "restarting": state.get("Restarting"),
        }
    return summary


def _check_gateway(group: str) -> dict[str, Any]:
    if group == "off":
        return {"note": "not used"}
    status = stack.control(group)
    loaded = set(status.get("loaded") or [])
    limits = status.get("limits") or {}
    problems = []
    if "embedding" not in loaded:
        problems.append("embedding credential missing")
    if group == "legacy" and "chat" not in loaded:
        problems.append("legacy chat credential missing")
    if (limits.get("embedding") or 0) < 2000:
        problems.append("embedding limit below 2000")
    if group == "legacy" and (limits.get("chat") or 0) < 500:
        problems.append("legacy chat limit below 500")
    result = {
        "calls": status.get("calls"),
        "limits": limits,
        "loaded": sorted(loaded),
        "problems": problems,
    }
    if problems:
        raise RuntimeError(f"gateway preflight failed for {group}: {problems}")
    return result


def _run_ready_check(group: str) -> dict[str, Any]:
    completed = subprocess.run(
        [sys.executable, "-B", str(SCRATCH / "ready.py"), group],
        cwd=SCRATCH,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=180,
    )
    return {
        "returncode": completed.returncode,
        "stdout": completed.stdout.strip(),
        "stderr": completed.stderr.strip(),
    }


def preflight(run_dir: Path, groups: tuple[str, ...]) -> dict[str, Any]:
    script = load_script(SCRATCH / "review.md")
    workspaces = {}
    for group in groups:
        workspace = WORKSPACES[group]
        workspaces[group] = verify_initial_workspace(workspace)
    hashes = {
        group: {item["name"]: item["sha256"] for item in summary["files"]}
        for group, summary in workspaces.items()
    }
    if len({json.dumps(value, sort_keys=True) for value in hashes.values()}) > 1:
        raise RuntimeError(f"workspace sample hashes differ: {hashes}")
    git = {
        group: _git_summary(WORKTREE_ROOT / f"mem-eval-{group}" / "Icarus")
        for group in groups
    }
    containers = {group: _check_containers(group) for group in groups}
    for group, services in containers.items():
        for name, state in services.items():
            if state.get("error"):
                raise RuntimeError(f"container unavailable: {name}: {state['error']}")
            if state.get("status") != "running" or state.get("health") not in (None, "healthy"):
                raise RuntimeError(f"container not healthy: {name}: {state}")
    gateway = {group: _check_gateway(group) for group in groups}
    ready_checks = {}
    for group in groups:
        check = _run_ready_check(group)
        ready_checks[group] = check
        if check["returncode"] != 0:
            raise RuntimeError(
                f"ready.py check failed for {group}: {check['stdout']} {check['stderr']}"
            )
    result = {
        "checked_at": _utc_now(),
        "groups": list(groups),
        "script_shape": {
            "sessions": len(script),
            "turns": sum(len(session.turns) for session in script),
            "turns_per_session": [len(session.turns) for session in script],
        },
        "workspaces": workspaces,
        "git": git,
        "containers": containers,
        "gateway": gateway,
        "ready_checks": ready_checks,
        "main_model_key_present": bool(os.getenv("DEEPSEEK_API_KEY", "").strip()),
    }
    _write_json(run_dir / "preflight.json", result)
    return result


def _run_group_process(
    group: str,
    run_dir: Path,
    *,
    key: str,
    turn_timeout: float,
    background_timeout: float,
) -> int:
    log_path = run_dir / "logs" / f"{group}.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    env["DEEPSEEK_API_KEY"] = key
    env["PYTHONUNBUFFERED"] = "1"
    command = [
        sys.executable,
        "-B",
        str(SCRATCH / "eval_driver.py"),
        "--group",
        group,
        "--run-dir",
        str(run_dir),
        "--review",
        str(SCRATCH / "review.md"),
        "--turn-timeout",
        str(turn_timeout),
        "--background-timeout",
        str(background_timeout),
    ]
    with log_path.open("a", encoding="utf-8") as log:
        process = subprocess.Popen(
            command,
            cwd=SCRATCH,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        assert process.stdout is not None
        for line in process.stdout:
            line = redact_secrets(line)
            log.write(line)
            log.flush()
            print(line, end="", flush=True)
        return process.wait()


def run_all(
    run_dir: Path,
    *,
    groups: tuple[str, ...],
    seed: int,
    turn_timeout: float,
    background_timeout: float,
    continue_run: bool,
) -> tuple[int, dict[str, Any]]:
    run_dir = run_dir.resolve()
    if run_dir.exists() and any(run_dir.iterdir()) and not continue_run:
        raise FileExistsError(f"run directory is not empty: {run_dir}")
    run_dir.mkdir(parents=True, exist_ok=True)
    for group in groups:
        existing = run_dir / "groups" / group
        if existing.exists() and any(existing.iterdir()):
            raise FileExistsError(f"group directory already exists: {existing}")
    key = os.getenv("DEEPSEEK_API_KEY", "").strip()
    if not key:
        key = getpass.getpass("DeepSeek API key (hidden): ").strip()
    if not key:
        raise RuntimeError("DeepSeek API key is required")
    os.environ["DEEPSEEK_API_KEY"] = key
    started_at = _utc_now()
    preflight_result = preflight(run_dir, groups)
    exit_code = 0
    group_results: dict[str, Any] = {}
    for group in groups:
        print(f"=== starting group {group} ===", flush=True)
        code = _run_group_process(
            group,
            run_dir,
            key=key,
            turn_timeout=turn_timeout,
            background_timeout=background_timeout,
        )
        summary_path = run_dir / "groups" / group / "summary.json"
        manifest_path = run_dir / "groups" / group / "manifest.json"
        summary = None
        if summary_path.is_file():
            summary = json.loads(summary_path.read_text(encoding="utf-8"))
        group_results[group] = {
            "returncode": code,
            "summary_file": str(summary_path) if summary_path.is_file() else None,
            "manifest_file": str(manifest_path) if manifest_path.is_file() else None,
            "completed_turns": summary.get("completed_turns") if summary else 0,
            "anomalies": summary.get("anomalies") if summary else [],
        }
        print(
            f"=== group {group} exit={code} completed="
            f"{group_results[group]['completed_turns']} ===",
            flush=True,
        )
        if code != 0:
            exit_code = code
            break
    blind = generate_blind(run_dir, seed=seed)
    group_manifests = {}
    group_summaries = {}
    for group in GROUPS:
        manifest_path = run_dir / "groups" / group / "manifest.json"
        summary_path = run_dir / "groups" / group / "summary.json"
        if manifest_path.is_file():
            group_manifests[group] = str(manifest_path)
        if summary_path.is_file():
            group_summaries[group] = str(summary_path)
    anomalies = []
    for group in GROUPS:
        entry = group_results.get(group)
        if entry:
            anomalies.extend(
                {"group": group, **item} for item in entry.get("anomalies") or []
            )
    result = {
        "run_dir": str(run_dir),
        "started_at": started_at,
        "ended_at": _utc_now(),
        "groups_requested": list(groups),
        "group_results": group_results,
        "group_manifests": group_manifests,
        "group_summaries": group_summaries,
        "blind": blind,
        "anomalies": anomalies,
        "complete": all(
            group_results.get(group, {}).get("returncode") == 0
            and group_results.get(group, {}).get("completed_turns") == 50
            for group in GROUPS
        ),
        "preflight_file": str(run_dir / "preflight.json"),
        "blind_key_file": str(run_dir / "blind_key.json"),
    }
    _write_json(run_dir / "manifest.json", result)
    _write_json(
        run_dir / "summary.json",
        {
            "run_dir": str(run_dir),
            "complete": result["complete"],
            "completed_turns": {
                group: group_results.get(group, {}).get("completed_turns", 0)
                for group in GROUPS
            },
            "anomaly_count": len(anomalies),
            "anomalies": anomalies,
            "blind": blind,
        },
    )
    return exit_code, result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-dir", required=True)
    parser.add_argument("--groups", default="off,legacy,current")
    parser.add_argument("--seed", type=int, default=20261216)
    parser.add_argument("--turn-timeout", type=float, default=600.0)
    parser.add_argument("--background-timeout", type=float, default=180.0)
    parser.add_argument("--continue-run", action="store_true")
    args = parser.parse_args(argv)
    groups = tuple(item.strip() for item in args.groups.split(",") if item.strip())
    for group in groups:
        if group not in GROUPS:
            parser.error(f"unknown group: {group}")
    started = time.perf_counter()
    try:
        exit_code, result = run_all(
            Path(args.run_dir),
            groups=groups,
            seed=args.seed,
            turn_timeout=args.turn_timeout,
            background_timeout=args.background_timeout,
            continue_run=args.continue_run,
        )
    except Exception as exc:
        print(
            f"RUN_ERROR: {type(exc).__name__}: {redact_secrets(str(exc))}",
            file=sys.stderr,
        )
        return 1
    summary = {
        "RunDir": result["run_dir"],
        "Complete": result["complete"],
        "CompletedTurns": {
            group: result["group_results"].get(group, {}).get("completed_turns", 0)
            for group in GROUPS
        },
        "Anomalies": len(result["anomalies"]),
        "BlindTurns": result["blind"]["turns"],
        "ElapsedSeconds": round(time.perf_counter() - started, 1),
    }
    print(json.dumps(summary, ensure_ascii=False))
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
