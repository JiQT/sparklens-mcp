"""Historical comparison, planner guardrails, provider routing and local HTTP checks."""

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from spark_history_mcp.diagnostics.history import analyze_history, compare
from spark_history_mcp.studio import agent, models, web


def row(ms):
    return {"ms": ms, "metrics": {"disk_bytes_spilled": 0}}


@pytest.mark.parametrize(
    "current,expected", [(664, "within_threshold"), (806, "watch"), (838, "regressed")]
)
def test_mad(current, expected):
    result = compare(
        row(current), [row(x) for x in (706, 536, 664, 667, 688, 619, 625)], 20
    )
    assert (
        result["baseline_ms"],
        result["mad_ms"],
        result["p95_ms"],
        result["cutoff_ms"],
    ) == (664, 39, 706, 837.46)
    assert result["status"] == expected
    assert result["metric_changes"]["disk_bytes_spilled"]["delta_pct"] is None


def test_exact_threshold():
    assert compare(row(120), [row(100)] * 3, 20)["status"] == "regressed"
    assert compare(row(1000), [row(100)] * 2, 20)["status"] == "insufficient_history"


def test_history_filters():
    def app(i, version="3.5", name="loan"):
        return SimpleNamespace(
            id=str(i),
            name=name,
            attempts=[
                SimpleNamespace(
                    completed=True,
                    start_time_epoch=i * 100,
                    end_time_epoch=i * 100 + 90,
                    app_spark_version=version,
                    duration=90,
                    attempt_id=None,
                )
            ],
        )

    client = Mock()
    client.get_application.return_value = app(10)
    client.list_applications.return_value = [
        app(10),
        app(11),
        app(1),
        app(2),
        app(3),
        app(4),
        app(5),
        app(6),
        app(7, "4.0"),
        app(8, name="other"),
    ]

    def jobs(app_id, **kwargs):
        return [
            SimpleNamespace(job_group="warmup", status="FAILED"),
            SimpleNamespace(
                job_group="measure",
                status="SUCCEEDED",
                stage_ids=[1],
                submission_time="2026-01-01T00:00:01GMT",
                completion_time="2026-01-01T00:00:00GMT"
                if app_id == "6"
                else "2026-01-01T00:00:02GMT",
            ),
        ]

    client.list_jobs.side_effect = jobs
    client.list_stages.return_value = []
    result = analyze_history(client, "10", window=3, job_group="measure")
    assert [r["app_id"] for r in result["history"]] == ["3", "4", "5"]
    assert result["baseline_ms"] == 1000
    assert result["excluded"] == {"negative_job_time": 1, "spark_version": 1}
    assert analyze_history(client, "10")["status"] == "invalid_target"


@pytest.mark.parametrize(
    "args",
    [{"window": 2}, {"window": 31}, {"threshold_pct": 0}, {"baseline_group": "wrong"}],
)
def test_bad_parameters(args):
    with pytest.raises(ValueError):
        analyze_history(None, "x", **args)


class Fake:
    def __init__(self):
        self.ids = []

    async def call_tool(self, name, args):
        if name == "list_applications":
            result = [dict(id="loan", name="private name")]
        elif name == "analyze_performance_regression":
            result = [dict(status="insufficient_history", history=[])]
        elif name == "list_stages":
            result = [
                dict(status="COMPLETE", stageId=i, attemptId=0, numTasks=4)
                for i in range(8)
            ]
        elif name == "analyze_data_skew":
            self.ids.append(args["stage_id"])
            result = [
                dict(
                    stage_id=args["stage_id"],
                    status="insufficient_data",
                    priority="none",
                    evidence=[],
                    executor_candidates=[],
                    partitions=4,
                )
            ]
        else:
            assert name == "get_job_bottlenecks"
            result = [
                dict(
                    resource_bottlenecks=dict(
                        gc_pressure_ratio=0, memory_spill_stages=[]
                    )
                )
            ]
        return SimpleNamespace(
            is_error=False,
            content=[SimpleNamespace(text=json.dumps(x)) for x in result],
        )


async def test_offline_pinning_and_budget(monkeypatch):
    provider = AsyncMock()
    monkeypatch.setattr(agent, "ask", provider)
    for params, expected in [
        ({"stage_id": 4}, [4]),
        ({"stage_id": 0}, [0]),
        ({"max_stages": 6}, list(range(6))),
    ]:
        c = Fake()
        await agent.investigate(c, agent.Request(app_id="loan", **params))
        assert c.ids == expected
    provider.assert_not_awaited()
    with pytest.raises(ValueError):
        await agent.investigate(Fake(), agent.Request(app_id="loan", stage_id=9))


@pytest.mark.parametrize("provider", ["deepseek", "openai"])
async def test_provider_chooses_only_visible_stages(monkeypatch, provider):
    monkeypatch.setenv(provider.upper() + "_API_KEY", "unit")
    c = Fake()
    planner = AsyncMock(
        side_effect=['{"stage":4}', '{"stage":1}', "test recommendation"]
    )
    monkeypatch.setattr(agent, "ask", planner)
    r = await agent.investigate(
        c, agent.Request(app_id="loan", provider=provider, max_stages=2)
    )
    assert c.ids == [4, 1]
    assert "private name" not in str(planner.call_args_list)
    assert r["model_text"] == "test recommendation"


@pytest.mark.parametrize(
    "bad", ['{"stage":999}', '{"stage":true}', "garbage", TimeoutError()]
)
async def test_restricted_fallback(monkeypatch, bad):
    monkeypatch.setenv("OPENAI_API_KEY", "unit")
    c = Fake()
    planner = AsyncMock(side_effect=[bad])
    monkeypatch.setattr(agent, "ask", planner)
    r = await agent.investigate(
        c, agent.Request(app_id="loan", provider="openai", max_stages=2)
    )
    assert c.ids == [0, 1] and r["warnings"] and not r["model_text"]
    assert planner.await_count == 1


@pytest.mark.parametrize("provider", ["deepseek", "openai"])
async def test_model_http_contract(monkeypatch, provider):
    monkeypatch.setenv(provider.upper() + "_API_KEY", "unit")
    post = AsyncMock(
        return_value=Mock(json=lambda: {"choices": [{"message": {"content": "ok"}}]})
    )
    monkeypatch.setattr(models.httpx.AsyncClient, "post", post)
    assert await models.ask(provider, "instruction", {"stage": 1}) == "ok"
    assert post.call_args.args[0] == models.PROVIDERS[provider][0]
    assert post.call_args.kwargs["headers"]["Authorization"] == "Bearer unit"
    assert post.call_args.kwargs["json"]["messages"][1]["content"] == '{"stage": 1}'


def test_local_http(monkeypatch, tmp_path):
    monkeypatch.setattr(models, "CONFIG_PATH", tmp_path / "config.toml")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    headers = {"x-sparklens": "1", "origin": "http://testserver"}
    with TestClient(web.app) as client:
        assert client.get("/").status_code == 200
        assert client.get("/static/ui.js").status_code == 200
        assert client.post("/api/investigate", json={}).status_code == 403
        assert (
            client.post(
                "/api/investigate",
                headers=headers,
                json={"app_id": "a", "provider": "openai"},
            ).status_code
            == 400
        )
        assert (
            client.post(
                "/api/investigate",
                headers=headers,
                json={"app_id": "a", "max_stages": 7},
            ).status_code
            == 422
        )
    with pytest.raises(ValidationError):
        agent.Request(app_id="a", provider="unknown")


@pytest.mark.parametrize("provider", ["openai", "deepseek"])
async def test_global_settings(monkeypatch, tmp_path, provider, caplog):
    path = tmp_path / "config.toml"
    monkeypatch.setattr(models, "CONFIG_PATH", path)
    prefix = provider.upper()
    monkeypatch.delenv(prefix + "_API_KEY", raising=False)
    monkeypatch.delenv(prefix + "_MODEL", raising=False)
    assert not models.configured(provider)
    path.write_text(f'[{provider}]\napi_key="unit"\nmodel="demo"', encoding="utf-8-sig")
    assert models.configured(provider)
    post = AsyncMock(
        return_value=Mock(json=lambda: {"choices": [{"message": {"content": "ok"}}]})
    )
    monkeypatch.setattr(models.httpx.AsyncClient, "post", post)
    await models.ask(provider, "prompt", {})
    assert post.call_args.kwargs["json"]["model"] == "demo"
    assert post.call_args.kwargs["headers"]["Authorization"] == "Bearer unit"
    monkeypatch.setenv(prefix + "_API_KEY", "override")
    monkeypatch.setenv(prefix + "_MODEL", "from-env")
    assert models._settings(provider) == ("override", "from-env")
    monkeypatch.delenv(prefix + "_API_KEY")
    path.write_text(f'[{provider}]\napi_key="broken-secret', encoding="utf8")
    assert not models.configured(provider)
    assert "broken-secret" not in caplog.text
