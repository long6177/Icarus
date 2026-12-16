"""Exercise one isolated Agent turn; record the outbound request without a live conversation."""
import asyncio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json, os, sys, tempfile, threading
from pathlib import Path
from uuid import uuid4, UUID

import httpx
import stack

assert stack.PHASE == "check"
group = sys.argv[1]
worktree = (Path.home() / ".codex/worktrees") / ("mem-eval-" + group) / "Icarus"
app = worktree / "apps/agent"
sys.path[:0] = [str(app / "src"), str(app / "scripts"), str(worktree)]
import memory_eval
import agent_app.application.session_runtime as sr
assert Path(sr.__file__).is_relative_to(app)
expected = {"legacy":{"memory","knowledge","relationship"}, "current":{"icarus-mem"}, "off":set()}[group]
payloads = []
fact = "我每次发布蓝叶项目时都要先运行校验步骤 YT935。"
question = "发布蓝叶项目时，我惯例先做什么？只答步骤编号。"


class Recorder(BaseHTTPRequestHandler):
    def log_message(self,*args):
        pass

    def do_POST(self):
        data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        payloads.append(data)
        stream = data.get("stream")
        item = dict(index=0,finish_reason="stop")
        item["delta" if stream else "message"] = dict(role="assistant", content="收到")
        result = dict(id="test",model=data["model"],created=1,object="chat.completion.chunk" if stream else "chat.completion",
                      choices=[item], usage=dict(prompt_tokens=2,completion_tokens=1,total_tokens=3))
        encoded = json.dumps(result).encode()
        if stream:
            encoded = b"data: "+encoded+b"\n\ndata: [DONE]\n\n"
        self.send_response(200)
        self.send_header("Content-Type","text/event-stream" if stream else "application/json")
        self.send_header("Content-Length",str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)


def post(path, **data):
    reply=httpx.post("http://127.0.0.1:18083/api/app/"+path,json=data,timeout=35,trust_env=False).json()
    assert reply["code"] == 0,reply["code"]
    return reply["data"]


async def run(root, server):
    workspace = root / "workspace"
    workspace.mkdir()
    opts = {}
    if group == "legacy":
        os.environ.update(stack.agent_env())
        opts["user_id"] = "check-user"
    if group == "current":
        channel = post("channels",name="probe-"+uuid4().hex[:8],description="synthetic")["channel"]["id"]
        post("records",channel_id=channel,source_ref="check",rules=[
            dict(ref="r",content=fact,importance=1.,source_trust=1.,source="user_stated")])
        opts["channel_id"] = UUID(channel)
    api = memory_eval.create_api(root/"data", api_key="local-only",base_url="http://127.0.0.1:"+str(server.server_port),**opts)
    await api.start()
    try:
        sid = await api.create_session(workspace,"probe")
        runtime = next(iter(api._entries.values())).runtime
        host = runtime.runtime_host
        loaded = set(host.graph.registrations) & {"memory","knowledge","relationship","icarus-mem"}
        print(group, "loaded", sorted(loaded),flush=True)
        assert loaded == expected
        if group == "legacy":
            host.get_plugin("relationship").backend.find("蓝叶")
            catalog = host.get_plugin("knowledge").backend.list()
            assert not catalog.documents
            print("OpenKB and RelaMem adapters OK",flush=True)
            if "--seed" in sys.argv:
                old = host.get_plugin("memory")
                records = await asyncio.to_thread(old.backend.remember,fact,workspace_key=old.workspace_key,
                                                  scope="global",metadata={"origin":"synthetic"})
                print("Mem0 infer=True records",len(records),flush=True)
                assert records
        accepted = await api.submit(workspace,sid,question,submission_id=uuid4().hex)
        async with asyncio.timeout(50):
            while True:
                status=api.get_task_status(workspace,sid,accepted.task_id)
                if status.lifecycle in {"failed","cancelled","completed"}:
                    assert status.lifecycle == "completed", status.lifecycle
                    break
                await asyncio.sleep(.05)
            if group == "current":
                while runtime.memory_turns.pending_extractions:
                    await asyncio.sleep(.05)
        main = next(p for p in payloads if p.get("tools"))
        visible = "YT935" in json.dumps(main["messages"], ensure_ascii=False)
        print("visible",visible,"mock model requests",len(payloads),flush=True)
        assert visible == (group != "off")
        if group=="off":
            assert not [t for t in runtime.tool_registry.names() if t.startswith(("memory_", "knowledge_", "rela_", "relationship_"))]
            assert "memory_recall" not in json.dumps(main)
        if group=="current":
            assert len([p for p in payloads if p.get("tools")]) >= 2
    finally:
        await api.stop()


with tempfile.TemporaryDirectory() as root, ThreadingHTTPServer(("127.0.0.1",0),Recorder) as server:
    threading.Thread(target=server.serve_forever,daemon=True).start()
    try:
        asyncio.run(run(Path(root),server))
    finally:
        server.shutdown()
