"""Create an isolated current session API for the memory comparison."""

from pathlib import Path
from uuid import UUID

from agent_app.application.controllers.session_api import SessionApi
from agent_app.config import ConfigModel, LLMConfig, ModelSettings, ThinkMode
from agent_app.contracts.memory import MemoryChannelBinding
from icarus.core.identity import SessionIdentity


def create_api(
    data_dir: Path,
    *,
    api_key: str,
    channel_id: UUID,
    base_url: str = "https://api.deepseek.com",
) -> SessionApi:
    """Use a dedicated data directory shared only by sessions of this run."""
    model = LLMConfig(
        model_name="deepseek-flash",
        context_window=1_000_000,
        max_tokens=2048,
        temperature=0,
        default_think_level=ThinkMode.LOW,
    )
    config = ConfigModel(
        icarus_data_dir=data_dir,
        openai_api_key=api_key,
        openai_base_url=base_url,
        anthropic_base_url="",
        model_settings=ModelSettings(thinking=model, perception=model),
        runtime={
            "plugin_config": {"icarus-mem": {"endpoint": "http://127.0.0.1:18083"}}
        },
    )

    async def resolve_binding(identity: SessionIdentity) -> MemoryChannelBinding:
        return MemoryChannelBinding(channel_id=channel_id)

    return SessionApi(config_loader=lambda: config, memory_binding_resolver=resolve_binding)
