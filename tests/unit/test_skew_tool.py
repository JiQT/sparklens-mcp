"""MCP stage selection and pagination checks."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from spark_history_mcp.models.mcp_types import StageTask
from spark_history_mcp.tools import tools


def test_uses_latest_attempt_across_pages(monkeypatch):
    client = Mock()
    client.list_stage_attempts.return_value = [
        SimpleNamespace(attempt_id=i, status="COMPLETE", num_tasks=5) for i in (2, 0)
    ]
    monkeypatch.setattr(tools, "get_client_or_default", lambda *args: client)
    monkeypatch.setattr(tools, "_SKEW_PAGE_SIZE", 2)
    tasks = [
        StageTask(
            status="SUCCESS", partition_id=i, shuffle_read_records=100 if i == 4 else 1
        )
        for i in range(5)
    ]

    def page(*args, **kwargs):
        assert kwargs["stage_attempt_id"] == 2
        assert kwargs["app_attempt_id"] == "3"
        assert kwargs["server"] == "local"
        assert kwargs["status"] == "success"
        offset = kwargs["offset"]
        return tasks[offset : offset + kwargs["length"]]

    reader = Mock(side_effect=page)
    monkeypatch.setattr(tools, "list_stage_tasks", reader)
    report = tools.analyze_data_skew(
        "app", 4, app_attempt_id="3", server="local", ctx=Mock()
    )
    assert report["stage_attempt_id"] == 2
    assert report["evidence"][0]["partition_id"] == 4
    assert [c.kwargs["offset"] for c in reader.call_args_list] == [0, 2, 4, 5]


@pytest.mark.parametrize(
    "ids,reason",
    [
        ([1], "incomplete_or_inconsistent_partition_count"),
        ([1, 2, 2], "ambiguous_successful_attempts"),
    ],
)
def test_inconsistent_successes(monkeypatch, ids, reason):
    stage = Mock(
        return_value=SimpleNamespace(status="COMPLETE", num_tasks=2, attempt_id=0)
    )
    monkeypatch.setattr(tools, "get_stage", stage)
    monkeypatch.setattr(
        tools,
        "list_stage_tasks",
        Mock(
            side_effect=[[StageTask(partition_id=i, status="SUCCESS") for i in ids], []]
        ),
    )
    report = tools.analyze_data_skew("app", 4, stage_attempt_id=0, ctx=Mock())
    assert stage.call_args.kwargs["attempt_id"] == 0
    assert report["status"] == "insufficient_data"
    assert report["reasons"] == [reason]


def test_invalid_stage(monkeypatch):
    monkeypatch.setattr(
        tools,
        "get_stage",
        Mock(return_value=SimpleNamespace(status="ACTIVE", num_tasks=4)),
    )
    with pytest.raises(ValueError, match="completed stage"):
        tools.analyze_data_skew("app", 4, ctx=Mock())
    with pytest.raises(ValueError, match="non-negative"):
        tools.analyze_data_skew("app", -1, ctx=Mock())
