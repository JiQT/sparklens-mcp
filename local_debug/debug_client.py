"""Use Debug for embedded mode, or run with --stdio to test a separate server."""

import asyncio
import logging
import os
import sys
from pathlib import Path

from mcp import Client, StdioServerParameters

ROOT = Path(__file__).resolve().parents[1]
APP_ID = "app-20261224104703-0002"
logger = logging.getLogger(__name__)


async def main() -> None:
    os.environ.update(
        SHS_MCP_CONFIG=str(ROOT / "config.yaml"),
        SHS_SERVERS__LOCAL__URL="http://localhost:18080",
        SHS_MCP__TRANSPORT="stdio",
        AWS_EC2_METADATA_DISABLED="true",
    )

    from spark_history_mcp.models.mcp_types import StageTask

    if "--stdio" in sys.argv:
        env = {
            k: v
            for k, v in os.environ.items()
            if k.startswith("SHS_")
            or k
            in {
                "AWS_EC2_METADATA_DISABLED",
                "PATH",
                "SYSTEMROOT",
                "USERPROFILE",
                "TEMP",
                "TMP",
                "LOCALAPPDATA",
                "APPDATA",
                "PYTHONUTF8",
            }
        }
        server = StdioServerParameters(
            command=sys.executable,
            args=["-m", "spark_history_mcp.core.main"],
            env=env,
            cwd=str(ROOT),
        )
    else:
        from spark_history_mcp.core.app import mcp

        server = mcp

    async with Client(server, mode="legacy", cache=None) as client:
        tools = await client.list_tools()
        logger.info("Tools: %s", [tool.name for tool in tools.tools])
        apps = await client.call_tool("list_applications", {})
        if apps.is_error:
            raise RuntimeError(apps.content)
        logger.info("Applications: %s", len(apps.content))
        params = dict(app_id=APP_ID, stage_id=3, stage_attempt_id=0, length=100)
        result = await client.call_tool("list_stage_tasks", params)
        if result.is_error:
            raise RuntimeError(result.content)
        tasks = [StageTask.model_validate_json(item.text) for item in result.content]
        for task in tasks:
            logger.info(
                "Task %s Executor %s ms %s", task.index, task.executor_id, task.duration
            )
        if len(tasks) != 4:
            raise RuntimeError(
                f"Expected 4 tasks for {APP_ID} stage 3, got {len(tasks)}"
            )
        logger.info("SPARK_MCP_OK %s", APP_ID)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    asyncio.run(main())
