"""Create an isolated legacy session API for the memory comparison."""

from pathlib import Path

from agent_app.application.controllers.session_api import SessionApi
from agent_app.config import ConfigModel, LLMConfig, ModelSettings, ThinkMode


def create_api(
    data_dir: Path,
    *,
    api_key: str,
    user_id: str,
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
            "plugin_config": {
                "memory": {
                    "endpoint": "http://127.0.0.1:18888",
                    "user_id": user_id,
                    "agent_id": "icarus-eval",
                },
                "knowledge": {
                    "endpoint": "http://127.0.0.1:17566",
                    "knowledge_base": "icarus-eval",
                },
                "relationship": {"endpoint": "http://127.0.0.1:18767"},
            }
        },
    )
    return SessionApi(config_loader=lambda: config)
