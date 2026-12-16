"""Load exactly one worktree per process. Check service scopes without sending prompts."""
import asyncio
import os
from pathlib import Path
import sys
import tempfile
from uuid import UUID
import httpx
import stack

CHANNEL = "agent-comparison-1216"
USER = "agent-comparison-1216"
assert stack.PHASE == "eval"


def current_channel():
    base = "http://127.0.0.1:18083/api"
    with httpx.Client(trust_env=False) as client:
        response = client.get(base+"/domain/channels").raise_for_status().json()
        assert response["code"] == 0
        channels = response["data"]
        if channels["total"] == 0:
            result = client.post(base+"/app/channels", json={
                "name":CHANNEL,"description":"Synthetic comparison only"}).raise_for_status().json()
            assert result["code"] == 0
            return UUID(result["data"]["channel"]["id"])
        assert channels["total"] == 1 and channels["items"][0]["name"] == CHANNEL
        return UUID(channels["items"][0]["id"])


def create(group, directory, key):
    assert group in stack.GROUPS + ("off",)
    root = (Path.home() / ".codex/worktrees") / ("mem-eval-" + group) / "Icarus"
    app = root / "apps/agent"
    sys.path[:0] = [str(app/"src"), str(app/"scripts"), str(root)]
    options = {}
    if group == "legacy":
        os.environ.update(stack.agent_env())
        options["user_id"] = USER
    if group == "current":
        options["channel_id"] = current_channel()
    import memory_eval
    import agent_app.application.session_runtime as runtime
    assert Path(memory_eval.__file__).is_relative_to(app)
    assert Path(runtime.__file__).is_relative_to(app)
    return memory_eval.create_api(directory, api_key=key, **options)


async def check(group, directory):
    api = create(group, directory/"data", "local-check-only")
    workspace = directory/"empty"
    workspace.mkdir()
    await api.start()
    try:
        await api.create_session(workspace,"env-check")
        runtime = next(iter(api._entries.values())).runtime
        host = runtime.runtime_host
        loaded = set(host.graph.registrations) & {"memory","knowledge","relationship","icarus-mem"}
        assert loaded == {"off":set(),"legacy":{"memory","knowledge","relationship"},"current":{"icarus-mem"}}[group]
        if group == "current":
            binding = await host.get_plugin("icarus-mem").resolve_binding(runtime.identity)
            assert binding.channel_id == current_channel() and binding.auto_recall_enabled
            print("channel verified",binding.channel_id)
        elif group == "legacy":
            host.get_plugin("relationship").backend.find("env-check")
            assert not host.get_plugin("knowledge").backend.list().documents
            assert host.get_plugin("memory").user_id == USER
        print(group,"OK",sorted(loaded))
    finally:
        await api.stop()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as td:
        asyncio.run(check(sys.argv[1], Path(td)))
