"""Tests for forking a workflow with replacement input (time travel with new input)."""

from pathlib import Path
from typing import Any, List

import pytest

from crawlos import (
    CRAWLOS,
    CRAWLOSClient,
    SetWorkflowID,
    WorkflowSerializationFormat,
)
from crawlos._config import CRAWLOSConfig
from crawlos._error import CRAWLOSException
from crawlos._workflow_commands import normalize_fork_input


def test_normalize_fork_input_shapes() -> None:
    assert dict(normalize_fork_input([1, 2])) == {"args": (1, 2), "kwargs": {}}
    assert dict(normalize_fork_input((1,))) == {"args": (1,), "kwargs": {}}
    assert dict(normalize_fork_input({"order_id": "42"})) == {
        "args": (),
        "kwargs": {"order_id": "42"},
    }
    assert dict(normalize_fork_input({"args": [1], "kwargs": {"b": 2}})) == {
        "args": (1,),
        "kwargs": {"b": 2},
    }
    assert dict(normalize_fork_input({"args": [1]})) == {"args": (1,), "kwargs": {}}
    bad_values: List[Any] = [
        "nope",
        42,
        {"args": "nope"},
        {"kwargs": []},
        {"args": [], "extra": 1},
    ]
    for bad in bad_values:
        with pytest.raises(CRAWLOSException):
            normalize_fork_input(bad)


def test_fork_with_input_override(crawlos: CRAWLOS, client: CRAWLOSClient) -> None:
    @CRAWLOS.workflow()
    def process(order_id: str, currency: str = "USD") -> str:
        return f"{order_id}:{currency}"

    original = CRAWLOS.start_workflow(process, "order-1", currency="USD")
    assert original.get_result() == "order-1:USD"

    forked = CRAWLOS.fork_workflow(
        original.workflow_id,
        1,
        input={"args": ["order-2"], "kwargs": {"currency": "EUR"}},
    )
    assert forked.get_result() == "order-2:EUR"
    assert original.get_result() == "order-1:USD"

    status = forked.get_status()
    assert status.forked_from == original.workflow_id
    assert status.input == {
        "args": ("order-2",),
        "kwargs": {"currency": "EUR"},
    }

    # A kwargs-only mapping and a positional list shorthand also work.
    kwargs_fork = client.fork_workflow(
        original.workflow_id, 1, input={"order_id": "order-3", "currency": "BRL"}
    )
    assert kwargs_fork.get_result() == "order-3:BRL"

    positional_fork = client.fork_workflow(original.workflow_id, 1, input=["order-4"])
    assert positional_fork.get_result() == "order-4:USD"


def test_fork_mid_workflow_with_new_input(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    calls: List[str] = []

    @CRAWLOS.step()
    def load_config() -> str:
        calls.append("config")
        return "cfg"

    @CRAWLOS.step()
    def charge(order_id: str, amount: float) -> str:
        calls.append(f"charge:{order_id}:{amount}")
        return f"charged-{order_id}:{amount}"

    @CRAWLOS.workflow()
    def run(order_id: str, amount: float = 10.0) -> str:
        cfg = load_config()
        return f"{cfg}|{charge(order_id, amount)}"

    original = CRAWLOS.start_workflow(run, "order-1", amount=10.0)
    assert original.get_result() == "cfg|charged-order-1:10.0"
    assert calls == ["config", "charge:order-1:10.0"]

    # Step 1 (load_config) is copied from the original; step 2 (charge) runs
    # again with the forked input.
    forked = client.fork_workflow(
        original.workflow_id,
        2,
        input={"args": ["order-2"], "kwargs": {"amount": 99.0}},
    )
    assert forked.get_result() == "cfg|charged-order-2:99.0"
    assert calls == [
        "config",
        "charge:order-1:10.0",
        "charge:order-2:99.0",
    ]
    assert original.get_result() == "cfg|charged-order-1:10.0"


def test_fork_with_input_keeps_portable_serialization(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    @CRAWLOS.workflow(serialization_type=WorkflowSerializationFormat.PORTABLE)
    def process(order_id: str, meta: Any = None) -> str:
        return f"portable-{order_id}-{meta}"

    original = CRAWLOS.start_workflow(process, "order-1", meta={"n": 1})
    assert original.get_result() == "portable-order-1-{'n': 1}"

    forked = client.fork_workflow(
        original.workflow_id,
        1,
        input={"args": ["order-2"], "kwargs": {"meta": {"n": 2}}},
    )
    assert forked.get_result() == "portable-order-2-{'n': 2}"
    status = forked.get_status()
    assert status.input == {
        "args": ("order-2",),
        "kwargs": {"meta": {"n": 2}},
    }


@pytest.mark.asyncio
async def test_fork_with_input_async(crawlos: CRAWLOS, client: CRAWLOSClient) -> None:
    @CRAWLOS.workflow()
    async def process(order_id: str) -> str:
        return f"async-{order_id}"

    original = await CRAWLOS.start_workflow_async(process, "order-1")
    assert await original.get_result() == "async-order-1"

    forked = await CRAWLOS.fork_workflow_async(
        original.workflow_id, 1, input=["order-2"]
    )
    assert await forked.get_result() == "async-order-2"

    client_fork = await client.fork_workflow_async(
        original.workflow_id, 1, input={"args": ["order-3"]}
    )
    assert await client_fork.get_result() == "async-order-3"
    assert await original.get_result() == "async-order-1"


def test_fork_with_invalid_input_creates_nothing(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    @CRAWLOS.workflow()
    def process(order_id: str) -> str:
        return order_id

    original = CRAWLOS.start_workflow(process, "order-1")
    assert original.get_result() == "order-1"

    with SetWorkflowID("invalid-fork-id"):
        with pytest.raises(CRAWLOSException):
            client.fork_workflow(original.workflow_id, 1, input={"args": "nope"})
    with pytest.raises(CRAWLOSException):
        client.retrieve_workflow("invalid-fork-id")


def test_cli_fork_with_input(
    crawlos: CRAWLOS, client: CRAWLOSClient, config: CRAWLOSConfig
) -> None:
    from click.testing import CliRunner

    from crawlos.cli.cli import workflow as workflow_cli

    sys_db_url = config["system_database_url"]
    assert sys_db_url is not None

    @CRAWLOS.workflow()
    def process(order_id: str) -> str:
        return f"cli-{order_id}"

    original = CRAWLOS.start_workflow(process, "order-1")
    assert original.get_result() == "cli-order-1"

    result = CliRunner().invoke(
        workflow_cli,
        [
            "fork",
            original.workflow_id,
            "--step",
            "1",
            "--forked-workflow-id",
            "cli-forked",
            "--input",
            '{"args": ["order-2"]}',
            "--sys-db-url",
            sys_db_url,
        ],
    )
    assert result.exit_code == 0, result.output
    assert client.retrieve_workflow("cli-forked").get_result() == "cli-order-2"

    bad = CliRunner().invoke(
        workflow_cli,
        [
            "fork",
            original.workflow_id,
            "--input",
            "{not json",
            "--sys-db-url",
            sys_db_url,
        ],
    )
    assert bad.exit_code != 0
    assert "invalid JSON" in bad.output
