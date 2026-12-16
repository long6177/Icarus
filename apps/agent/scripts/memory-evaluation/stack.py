"""Local Compose control for the two isolated stacks."""
import getpass
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import warnings

ROOT = Path(__file__).resolve().parent
PHASE = os.getenv("EVAL_PHASE","eval")
assert PHASE in ("eval", "check")
GROUPS = ("legacy", "current")


def container(group, service):
    return f"icarus-{PHASE}-{group}-{service}-1"


def local(group, service, var):
    meta = subprocess.run(["docker","inspect","--format","{{json .Config.Env}}",container(group,service)],
                          capture_output=True)
    if meta.returncode:
        return None
    return dict(k.split("=",1) for k in json.loads(meta.stdout))[var]


def agent_env():
    return {"ICARUS_MEM0_API_KEY":local("legacy","mem0","ADMIN_API_KEY"),
            "RELA_MEM_API_TOKEN":local("legacy","rela-mem","RELA_MEM_API_TOKEN"),
            "ICARUS_OPENKB_API_TOKEN":local("legacy","openkb","OPENKB_API_TOKEN")}


def compose(group, *args):
    env = os.environ.copy()
    env["EVAL_WORKTREES"] = (Path.home() / ".codex/worktrees").as_posix()
    for dest, (service, var) in {
        "DB_PASS":("postgres","POSTGRES_PASSWORD"), "GRAPH_PASS":("graph","REDISCLI_AUTH"),
        "JWT":("mem0","JWT_SECRET"), "MEM0_TOKEN":("mem0","ADMIN_API_KEY"),
        "KB_TOKEN":("openkb","OPENKB_API_TOKEN"), "RELA_TOKEN":("rela-mem","RELA_MEM_API_TOKEN"),
    }.items():
        value = local(group, service, var) if group == "legacy" or dest=="DB_PASS" else None
        env[dest] = value or secrets.token_hex(32)
    subprocess.run(["docker","compose","-p","icarus-"+PHASE+"-"+group,
                    "-f","common.yaml","-f",group+".yaml",*args],cwd=ROOT,env=env,check=True)


def control(group, **data):
    command = ("import socket,sys; s=socket.socket(socket.AF_UNIX); s.connect('/tmp/credentials.sock'); "
               "s.sendall(sys.stdin.buffer.readline()); print(s.recv(4096).decode())")
    answer = subprocess.check_output(["docker","exec","-i",container(group,"embedding-proxy"),
                        "python","-Bc",command],input=(json.dumps(data)+"\n").encode())
    return json.loads(answer)


if __name__ == "__main__":
    action = sys.argv[1]
    if action == "up":
        for group in GROUPS:
            compose(group,"up","-d","--pull","never","--no-build","--wait","--wait-timeout","95")
    elif action == "stop-check" and PHASE == "check":
        for group in GROUPS:
            compose(group,"down","--timeout","5")
    elif action == "unlock":
        warnings.simplefilter("error",getpass.GetPassWarning)
        embedding = getpass.getpass("Embedding key (hidden): ")
        chat = getpass.getpass("Chat key (hidden): ")
        print(control("legacy", embedding=embedding, chat=chat))
        print(control("current", embedding=embedding))
    elif action == "status":
        for group in GROUPS:
            print(group, control(group))
    elif action == "limits":
        embeddings, legacy_chat = map(int,sys.argv[2:])
        if min(embeddings, legacy_chat) < 0:
            raise ValueError("Use nonnegative request counts")
        print(control("legacy", embedding_limit=embeddings, chat_limit=legacy_chat))
        print(control("current", embedding_limit=embeddings))
