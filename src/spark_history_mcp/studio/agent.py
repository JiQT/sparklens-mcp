"""Bounded LangGraph investigation over a read-only MCP client."""

import asyncio
import json
from typing import Literal, TypedDict

from langgraph.graph import END, START, StateGraph
from pydantic import BaseModel, ConfigDict, Field

from .models import ask, configured


class Request(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    app_id: str = Field(min_length=1, max_length=200, pattern=r"^[a-zA-Z0-9_.-]+$")
    provider: Literal["offline", "deepseek", "openai"] = "offline"
    focus: Literal["auto", "skew", "history"] = "auto"
    window: int = Field(default=7, ge=3, le=30)
    threshold: float = Field(default=20, gt=0, le=1000)
    max_stages: int = Field(default=3, ge=1, le=6)
    stage_id: int | None = Field(default=None, ge=0)


class State(TypedDict, total=False):
    history: dict
    stages: list
    queue: list
    reports: list
    trace: list
    warnings: list
    summary: list
    model_text: str
    selected: int
    use_model: bool
    plan: str
    resources: dict
    stop: str


async def call(client, name, **args):
    async with asyncio.timeout(75):
        response = await client.call_tool(name, args)
    if response.is_error:
        raise ValueError(f"{name} failed")
    return [json.loads(c.text) for c in response.content]


async def applications(client):
    rows = await call(client, "list_applications", status=["completed"], limit=500)
    return [
        dict(
            id=a["id"],
            name=a["name"],
            ms=a["attempts"][0]["duration"],
            start=a["attempts"][0]["startTimeEpoch"],
        )
        for a in rows
        if a.get("attempts") and a["attempts"][0]["completed"]
    ]


def scope(name):
    if name in {
        "P1-10 installment skew",
        "P1-10 installment serial",
        "P1-10 installment baseline",
    }:
        return dict(
            baseline_name="P1-10 installment baseline",
            job_group=name.split()[-1],
            baseline_group="baseline",
        )
    return {}


def compact(report):
    return dict(
        stage=report["stage_id"],
        status=report["status"],
        priority=report["priority"],
        partitions=report["partitions"],
        hits=[
            dict(
                partition=e["partition_id"],
                ratios=e["ratios"],
                signals=e["signals"],
                excess_ms=e["excess_ms"],
            )
            for e in report["evidence"][:4]
        ],
    )


def explain(s):
    h = s["history"]
    lines = []
    if h.get("baseline_ms"):
        level = {
            "regressed": "超过退化告警线",
            "watch": "超过相对阈值，但未越过波动保护线",
            "within_threshold": "未触发退化告警",
        }[h["status"]]
        lines.append(
            f"当前 {h['current']['ms']:,} ms，较 {len(h['history'])} 次基线中位数变化 {h['change_pct']:+.2f}%，{level}。"
        )
    elif h["status"] == "invalid_target":
        lines.append("当前运行存在失败、缺失或异常时间，无法比较历史耗时。")
    else:
        lines.append(
            f"仅找到 {len(h['history'])} 个有效历史样本，至少需要 3 个，暂不判定性能退化。"
        )
    for r in s["reports"]:
        prefix = f"Stage {r['stage_id']}"
        hot = [e for e in r["evidence"] if e["hot_metrics"]]
        if hot:
            e = max(hot, key=lambda t: max(t["ratios"][k] for k in t["hot_metrics"]))
            key = max(e["hot_metrics"], key=e["ratios"].get)
            label = {
                "shuffle_read_records": "Shuffle 记录数",
                "shuffle_read_bytes": "Shuffle 字节数",
                "input_bytes": "输入字节数",
                "input_records": "输入行数",
            }[key]
            lines.append(
                f"{prefix} 的分区 {e['partition_id']} {label}达到中位数的 {e['ratios'][key]:.2f} 倍。"
                + ("同时存在慢任务。" if e["slow"] else "耗时影响待确认。")
            )
            lines.append(
                "查看 Exchange 前能否先做局部聚合，并核对分组键频率。"
                if key.startswith("shuffle")
                else "核对输入文件大小和切片分布。"
            )
        elif r["status"] == "single_partition":
            lines.append(prefix + " 仅一个分区，请确认是否为最终汇总。")
        elif r["status"] == "insufficient_data":
            lines.append(prefix + " 的分区证据不足，不能据此排除倾斜。")
        else:
            lines.append(prefix + " 未触发数据量倾斜规则。")
        if r["executor_candidates"]:
            lines.append(
                "复核执行器 "
                + ", ".join(r["executor_candidates"])
                + " 的同负载任务和主机指标。"
            )
    return list(dict.fromkeys(lines))


async def investigate(client, req: Request):
    if req.provider != "offline" and not configured(req.provider):
        raise ValueError("未配置所选模型的 API Key")
    app = req.app_id

    async def history(s):
        rows = await call(client, "list_applications", app_id=app)
        if not rows or rows[0]["id"] != app:
            raise ValueError("未找到该应用")
        opts = scope(rows[0]["name"])
        (h,) = await call(
            client,
            "analyze_performance_regression",
            app_id=app,
            window=req.window,
            threshold_pct=req.threshold,
            **opts,
        )
        return dict(
            history=h,
            reports=[],
            warnings=[],
            model_text="",
            use_model=req.provider != "offline",
            trace=[
                dict(tool="list_applications", detail="确认应用与实验分组"),
                dict(
                    tool="analyze_performance_regression",
                    detail=f"保留 {len(h['history'])} 次有效历史运行",
                ),
            ],
        )

    async def profile(s):
        stages = await call(client, "list_stages", app_id=app)
        rows = [
            dict(
                id=t["stageId"],
                attempt=t["attemptId"],
                tasks=t["numTasks"],
                shuffle=t.get("shuffleReadRecords") or 0,
                read_bytes=t.get("shuffleReadBytes") or 0,
                run=t.get("executorRunTime") or 0,
                inputs=t.get("inputRecords") or 0,
            )
            for t in stages
            if t["status"] == "COMPLETE" and t["numTasks"]
        ]
        latest = {}
        for row in sorted(rows, key=lambda x: x["attempt"]):
            latest[row["id"]] = row
        rows = list(latest.values())
        allowed = s["history"].get("current", {}).get("stage_ids", [])
        if req.stage_id is not None:
            queue = [t for t in rows if t["id"] == req.stage_id]
            if not queue:
                raise ValueError("指定 Stage 未完成或不存在")
        else:
            queue = [t for t in rows if not allowed or t["id"] in allowed]
            if s["history"].get("job_group") and not allowed:
                queue = []
            if s["history"].get("status") == "invalid_target":
                queue = []
        queue.sort(
            key=lambda t: (t["tasks"] >= 5, t["shuffle"] > 0, t["shuffle"], t["run"]),
            reverse=True,
        )
        return dict(
            stages=rows,
            queue=queue,
            trace=s["trace"]
            + [
                dict(
                    tool="list_stages",
                    detail=f"{len(rows)} 个完成阶段，{len(queue)} 个候选",
                )
            ],
        )

    async def choose(s):
        candidates = s["queue"][:8]
        selected = candidates[0]["id"]
        plan = "按分区数、Shuffle 记录数和执行时间排序"
        warnings = s["warnings"].copy()
        use = s["use_model"]
        if use and len(candidates) > 1:
            try:
                answer = await ask(
                    req.provider,
                    "从候选阶段选择最值得排查的一个。只返回 JSON 对象，唯一字段 stage 为整数。",
                    dict(
                        candidates=candidates,
                        focus=req.focus,
                        previous=[compact(x) for x in s["reports"]],
                    ),
                )
                stage = json.loads(answer)["stage"]
                if type(stage) is not int or stage not in {t["id"] for t in candidates}:
                    raise ValueError("Invalid stage")
                selected = stage
                plan = req.provider + " 在只读候选范围内选择"
            except Exception:
                warnings.append("模型规划失败，已转为离线规则。本轮不再请求模型。")
                use = False
        return dict(selected=selected, plan=plan, warnings=warnings, use_model=use)

    async def inspect_stage(s):
        stage = s["selected"]
        row = next(t for t in s["queue"] if t["id"] == stage)
        (report,) = await call(
            client,
            "analyze_data_skew",
            app_id=app,
            stage_id=stage,
            stage_attempt_id=row["attempt"],
        )
        trace = s["trace"] + [
            dict(tool="analyze_data_skew", detail=f"Stage {stage} · " + s["plan"])
        ]
        warnings = s["warnings"].copy()
        if report["partitions"] <= 500 and report["status"] != "insufficient_data":
            try:
                tasks = await call(
                    client,
                    "list_stage_tasks",
                    app_id=app,
                    stage_id=stage,
                    stage_attempt_id=row["attempt"],
                    status="success",
                    length=501,
                )
                if len(tasks) != report["partitions"]:
                    raise ValueError("Partial page")
                report["tasks"] = [
                    {
                        k: t.get(k)
                        for k in (
                            "partitionId",
                            "executorId",
                            "executorRunTime",
                            "inputRecords",
                            "inputBytes",
                            "shuffleReadRecords",
                            "shuffleReadBytes",
                            "jvmGcTime",
                        )
                    }
                    for t in tasks
                ]
                trace.append(
                    dict(
                        tool="list_stage_tasks", detail=f"复核 {len(tasks)} 个成功任务"
                    )
                )
            except Exception:
                warnings.append(f"Stage {stage} 明细不可用，保留统计结果。")
        return dict(
            queue=[t for t in s["queue"] if t["id"] != stage],
            reports=s["reports"] + [report],
            trace=trace,
            warnings=warnings,
        )

    def stop_reason(s):
        if req.stage_id is not None and s["reports"]:
            return "已检查指定阶段"
        if (
            s["reports"]
            and s["reports"][-1]["status"] == "skew_detected"
            and s["reports"][-1]["priority"] in ("investigate", "high")
            and req.focus != "history"
        ):
            return "已定位高优先级热点"
        if not s["queue"]:
            return "已遍历候选阶段" if s["reports"] else "没有可用的正式阶段"
        if len(s["reports"]) >= req.max_stages:
            return "达到阶段调查上限"
        return ""

    async def finish(s):
        warnings = s["warnings"].copy()
        trace = s["trace"].copy()
        resources = {}
        if req.focus != "skew" or any(
            r["priority"] in ("high", "investigate") for r in s["reports"]
        ):
            try:
                (b,) = await call(client, "get_job_bottlenecks", app_id=app, top_n=3)
                rb = b["resource_bottlenecks"]
                resources = dict(
                    gc=rb["gc_pressure_ratio"],
                    spill_stages=[x["stage_id"] for x in rb["memory_spill_stages"]],
                )
                trace.append(
                    dict(
                        tool="get_job_bottlenecks",
                        detail="交叉检查全应用 GC 和溢写（含预热）",
                    )
                )
            except Exception:
                warnings.append("补充资源指标不可用，未用于结论。")
        lines = explain(s)
        model_text = ""
        if s["use_model"]:
            try:
                h = s["history"]
                model_text = await ask(
                    req.provider,
                    "用中文给出不超过三条 Spark 排查建议。引用阶段编号和指标，区分推测和事实，不编造 SQL、业务键或收益。",
                    dict(
                        focus=req.focus,
                        trend={
                            k: h.get(k)
                            for k in (
                                "status",
                                "change_pct",
                                "baseline_ms",
                                "cutoff_ms",
                            )
                        },
                        stages=[compact(r) for r in s["reports"]],
                        resources=resources,
                    ),
                )
            except Exception:
                warnings.append("模型解释失败，已保留本地证据与规则结论。")
        return dict(
            trace=trace,
            resources=resources,
            summary=lines,
            warnings=warnings,
            model_text=model_text,
            stop=stop_reason(s),
        )

    graph = StateGraph(State)
    for name, fn in [
        ("history", history),
        ("profile", profile),
        ("choose", choose),
        ("inspect", inspect_stage),
        ("finish", finish),
    ]:
        graph.add_node(name, fn)
    graph.add_edge(START, "history")
    graph.add_edge("history", "profile")
    for node in ("profile", "inspect"):
        graph.add_conditional_edges(
            node, lambda state: "finish" if stop_reason(state) else "choose"
        )
    graph.add_edge("choose", "inspect")
    graph.add_edge("finish", END)
    async with asyncio.timeout(150):
        result = await graph.compile().ainvoke({"trace": []})
    return {
        k: result[k]
        for k in (
            "history",
            "stages",
            "reports",
            "trace",
            "warnings",
            "summary",
            "model_text",
            "resources",
            "stop",
        )
    }
