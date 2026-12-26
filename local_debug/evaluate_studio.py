"""Offline end-to-end regression checks on the local bank lab, without resubmitting Spark jobs."""

import argparse
import asyncio
import json
import logging
import os
from pathlib import Path

from spark_history_mcp.studio.agent import Request, call, investigate
from spark_history_mcp.studio.web import session

ROOT = Path(__file__).resolve().parents[1]
LOG = logging.getLogger(__name__)


def latest(root, phase):
    report = max((root / phase).glob("*/summary.json"), default=None)
    if not report:
        raise FileNotFoundError(f"Missing {phase} report in {root}")
    return json.loads(report.read_text(encoding="utf-8"))


async def evaluate(folder):
    sample = latest(folder, "p1-10")
    lab = latest(folder, "p3-7")
    if [r["case"] for r in sample["runs"]] != ["baseline"] * 7 + [
        "skew",
        "serial",
    ] or len(lab["runs"]) != 25:
        raise ValueError(
            "Expected 7 baselines, one skew and one serial run plus 25 P3-7 measurements"
        )
    results = []
    async with session() as client:
        for r in sample["runs"]:
            request = Request(app_id=r["app"], stage_id=4)
            data = await investigate(client, request)
            report = data["reports"][0]
            expected = {
                "baseline": "no_skew_detected",
                "skew": "skew_detected",
                "serial": "single_partition",
            }[r["case"]]
            if report["status"] != expected or report["partitions"] != len(r["rows"]):
                raise ValueError(r["app"])
            results.append(
                dict(
                    case=r["case"],
                    app=r["app"],
                    status=report["status"],
                    history=data["history"]["status"],
                )
            )
        target = sample["runs"][7]
        auto = await investigate(client, Request(app_id=target["app"]))
        trend = auto["history"]
        if len(trend["history"]) != 7 or not any(
            e["partition_id"] == target["rows"].index(max(target["rows"]))
            and e["hot_metrics"]
            for r in auto["reports"]
            if r["stage_id"] == 4
            for e in r["evidence"]
        ):
            raise ValueError(
                "Automatic investigation missed the hotspot or history cohort"
            )
        cross = []
        for run in lab["runs"]:
            for stage in run["shuffle_stages"]:
                (report,) = await call(
                    client,
                    "analyze_data_skew",
                    app_id=lab["app"],
                    stage_id=stage["stage"],
                    stage_attempt_id=stage["attempt"],
                )
                dist = report["distributions"]["shuffle_read_records"]
                if (dist["maximum"], dist["median"], report["partitions"]) != (
                    stage["peak"],
                    stage["median"],
                    stage["tasks"],
                ):
                    raise ValueError(run["group"])
                cross.append(
                    dict(
                        group=run["group"],
                        stage=stage["stage"],
                        status=report["status"],
                        priority=report["priority"],
                    )
                )
        if len(cross) != 30:
            raise ValueError("Unexpected shuffle-stage count")
        control = await investigate(
            client, Request(app_id="app-20261224104341-0000", max_stages=1)
        )
        if not control["history"]["excluded"].get("negative_job_time"):
            raise ValueError("Expected ODS negative-time sample was not excluded")
    return dict(
        lab_cases=results,
        automatic=auto,
        shuffle_checks=cross,
        ods_excluded=control["history"]["excluded"],
    )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser()
    parser.add_argument("--reports", type=Path, default=ROOT.parents[1] / "reports")
    folder = parser.parse_args().reports
    os.environ.setdefault("AWS_EC2_METADATA_DISABLED", "true")
    os.environ["SHS_MCP_CONFIG"] = str(ROOT / "config.yaml")
    os.environ["SHS_SERVERS__LOCAL__URL"] = "http://localhost:18080"
    os.environ["SHS_MCP__TRANSPORT"] = "stdio"
    result = asyncio.run(evaluate(folder))
    output = folder / "p7"
    output.mkdir(exist_ok=True)
    (output / "evaluation.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    LOG.info(
        "P4_P7_OK · 9 cases + automatic investigation + 30 shuffle stages + ODS · %s",
        output,
    )
