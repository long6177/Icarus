"""One synthetic streaming request using the Agent's actual model configuration."""
import asyncio
import getpass
from pathlib import Path
import sys
import tempfile
import warnings

app = (Path.home() / ".codex/worktrees/mem-eval-current/Icarus/apps/agent")
sys.path[:0] = [str(app / "src"), str(app / "scripts")]
import memory_eval
from uuid import uuid4
from agent_app.model_provider.factory import LLMFactory
from icarus.core.models.messages import Message, TextPart

async def test():
    warnings.simplefilter("error", getpass.GetPassWarning)
    secret = getpass.getpass("Chat key (hidden): ")
    with tempfile.TemporaryDirectory() as root:
        api = memory_eval.create_api(Path(root), api_key=secret, channel_id=uuid4())
        config = api._config_loader()
        llm = LLMFactory(config).create_llm(config.model_roles.agent)
        llm._async_client.max_retries = 0
        try:
            messages = [Message("user",[TextPart("这是一条接口连通性测试。只回复 OK。")])]
            reply = "".join([piece.text_delta or "" async for piece in llm.astream(messages)])
            print("model",llm.model_name,"stream ok",reply.strip()=="OK")
            assert reply.strip()=="OK"
        except Exception as err:
            print("error",type(err).__name__, getattr(err, "status_code", None),getattr(err,"param",None))
            raise SystemExit(1) from None
        finally:
            await llm.aclose()

asyncio.run(test())
