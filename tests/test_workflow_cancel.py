import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

# Public API
from crawlos import (
    CRAWLOS,
    ConfigFile,
    Queue,
    SetWorkflowID,
    WorkflowStatusString,
    _workflow_commands,
)


def test_basic(crawlos: CRAWLOS, config: ConfigFile) -> None:

    steps_completed = 0

    @CRAWLOS.step()
    def step_one() -> None:
        nonlocal steps_completed
        steps_completed += 1
        print("Step one completed!")

    @CRAWLOS.step()
    def step_two() -> None:
        nonlocal steps_completed
        steps_completed += 1
        print("Step two completed!")

    @CRAWLOS.workflow()
    def simple_workflow() -> None:
        step_one()
        crawlos.sleep(1)
        step_two()
        print("Executed Simple workflow")
        return

    # run the workflow
    simple_workflow()
    time.sleep(1)  # wait for the workflow to complete
    assert (
        steps_completed == 2
    ), f"Expected steps_completed to be 2, but got {steps_completed}"


def test_two_steps_cancel(crawlos: CRAWLOS, config: ConfigFile) -> None:

    steps_completed = 0

    @CRAWLOS.step()
    def step_one() -> None:
        nonlocal steps_completed
        steps_completed += 1
        print("Step one completed!")

    @CRAWLOS.step()
    def step_two() -> None:
        nonlocal steps_completed
        steps_completed += 1
        print("Step two completed!")

    @CRAWLOS.workflow()
    def simple_workflow() -> None:
        step_one()
        crawlos.sleep(2)
        step_two()
        print("Executed Simple workflow")
        return

    # run the workflow
    try:
        wfuuid = str(uuid.uuid4())
        with SetWorkflowID(wfuuid):
            simple_workflow()

        crawlos.cancel_workflow(wfuuid)
    except Exception as e:
        # time.sleep(1)  # wait for the workflow to complete
        assert (
            steps_completed == 1
        ), f"Expected steps_completed to be 1, but got {steps_completed}"

    crawlos.resume_workflow(wfuuid)
    time.sleep(1)

    assert (
        steps_completed == 2
    ), f"Expected steps_completed to be 2, but got {steps_completed}"


def test_two_transactions_cancel(crawlos: CRAWLOS, config: ConfigFile) -> None:

    tr_completed = 0

    @CRAWLOS.transaction()
    def transaction_one() -> None:
        nonlocal tr_completed
        tr_completed += 1
        print("Transaction one completed!")

    @CRAWLOS.transaction()
    def transaction_two() -> None:
        nonlocal tr_completed
        tr_completed += 1
        print("Step two completed!")

    @CRAWLOS.workflow()
    def simple_workflow() -> None:
        transaction_one()
        crawlos.sleep(2)
        transaction_two()
        print("Executed Simple workflow")
        return

    # run the workflow
    try:
        wfuuid = str(uuid.uuid4())
        with SetWorkflowID(wfuuid):
            simple_workflow()

        crawlos.cancel_workflow(wfuuid)
    except Exception as e:
        # time.sleep(1)  # wait for the workflow to complete
        assert (
            tr_completed == 1
        ), f"Expected tr_completed to be 1, but got {tr_completed}"

    crawlos.resume_workflow(wfuuid)
    time.sleep(1)

    assert (
        tr_completed == 2
    ), f"Expected steps_completed to be 2, but got {tr_completed}"

    # resume it a 2nd time

    crawlos.resume_workflow(wfuuid)
    time.sleep(1)

    assert (
        tr_completed == 2
    ), f"Expected steps_completed to be 2, but got {tr_completed}"
