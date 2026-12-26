"""Replay the ten P3 cases through the read-only analyze_data_skew tool."""

import argparse
import asyncio
import json
import logging
import os
from pathlib import Path

from mcp import Client

from spark_history_mcp.diagnostics import SkewReport

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_REPORT = ROOT.parents[1] / "reports/p1-10/20261226-115013/summary.json"
logger = logging.getLogger(__name__)


async def diagnose(client, app, stage):
    response = await client.call_tool(
        "analyze_data_skew", {"app_id": app, "stage_id": stage}
    )
    if response.is_error:
        raise RuntimeError(response.content)
    return SkewReport.model_validate_json(response.content[0].text)


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--report", type=Path, default=DEFAULT_REPORT)
    args = parser.parse_args()
    runs = json.loads(args.report.read_text(encoding="utf8"))["runs"]
    if [r["case"] for r in runs] != ["baseline"] * 7 + ["skew", "serial"] or len(
        {r["app"] for r in runs}
    ) != 9:
        raise ValueError("Expected nine distinct P1-10 applications")
    os.environ.update(
        SHS_MCP_CONFIG=str(ROOT / "config.yaml"),
        SHS_SERVERS__LOCAL__URL="http://localhost:18080",
        SHS_MCP__TRANSPORT="stdio",
        AWS_EC2_METADATA_DISABLED="true",
    )
    from spark_history_mcp.core.app import mcp

    async with Client(mcp, mode="legacy", cache=None) as client:
        tools = (await client.list_tools()).tools
        registered = next(t for t in tools if t.name == "analyze_data_skew")
        if not registered.annotations or not registered.annotations.read_only_hint:
            raise RuntimeError("Expected a read-only diagnostic")
        logger.info("Tools: %d including %s", len(tools), registered.name)
        for run in runs:
            report = await diagnose(client, run["app"], 4)
            expected = {
                "baseline": "no_skew_detected",
                "skew": "skew_detected",
                "serial": "single_partition",
            }
            if report.status != expected[run["case"]] or report.partitions != len(
                run["rows"]
            ):
                raise ValueError((run["app"], report))
            logger.info(
                "%s %s %s priority=%s",
                run["app"],
                run["case"],
                report.status,
                report.priority,
            )
            if run["case"] == "skew":
                hot = [e for e in report.evidence if e.hot_metrics]
                if len(hot) != 1 or hot[0].partition_id != run["rows"].index(
                    max(run["rows"])
                ):
                    raise ValueError(report)
                logger.info("%s", report.model_dump_json(indent=2))
        result = await diagnose(client, "app-20261224104703-0002", 3)
        if result.reasons != ["small_sample"]:
            raise ValueError(result)
        logger.info("ODS %s, P3_6_OK", result.status)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    asyncio.run(main())
