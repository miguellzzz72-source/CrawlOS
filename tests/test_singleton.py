import subprocess
import sys
import time
from os import path

import pytest

# Public API
from crawlos import CRAWLOS, SetWorkflowUUID, WorkflowHandle

# Private API used because this is a test
from crawlos.context import CRAWLOSContextEnsure, assert_current_crawlos_context
from tests.conftest import default_config


def test_crawlos_singleton() -> None:
    # Initialize singleton
    CRAWLOS.destroy()  # In case of other tests leaving it

    # Simulate an app that does some imports of its own code, then defines CRAWLOS,
    #    then imports more
    from tests.classdefs import CRAWLOSSendRecv, CRAWLOSTestClass, CRAWLOSTestRoles

    crawlos: CRAWLOS = CRAWLOS(None, default_config(), launch=False)

    from tests.more_classdefs import CRAWLOSWFEvents, wfFunc

    crawlos.launch()  # Usually framework (fastapi) does this via lifecycle event

    # Basics
    with SetWorkflowUUID("wfid"):
        res = wfFunc("f")
    assert res == "f1"

    res = CRAWLOSTestClass.test_workflow_cls("a", "b")
    assert res == "b1a"

    inst = CRAWLOSTestClass()
    res = inst.test_workflow("c", "d")
    assert res == "d1c"

    wh = CRAWLOS.start_workflow(CRAWLOSTestClass.test_workflow_cls, "a", "b")
    assert wh.get_result() == "b1a"

    wh = CRAWLOS.start_workflow(inst.test_workflow, "c", "d")
    assert wh.get_result() == "d1c"
    stati = CRAWLOS.get_workflow_status(wh.get_workflow_uuid())
    assert stati
    assert stati.config_name == "myconfig"
    assert stati.class_name == "CRAWLOSTestClass"
    wfhr: WorkflowHandle[str] = CRAWLOS.retrieve_workflow(wh.get_workflow_uuid())
    assert wfhr.workflow_uuid == wh.get_workflow_uuid()

    # Roles

    with CRAWLOSContextEnsure():
        with pytest.raises(Exception) as exc_info:
            CRAWLOSTestRoles.greetfunc("Nobody")
        assert "CRAWLOS Error 8" in str(exc_info.value)

        ctx = assert_current_crawlos_context()
        ctx.authenticated_roles = ["user", "admin"]
        res = inst.test_func_admin("admin")
        assert res == "myconfig:admin"

        assert CRAWLOSTestRoles.greetfunc("user") == "Hello user"

    # Send / Recv
    dest_uuid = str("sruuid1")

    with SetWorkflowUUID(dest_uuid):
        handle = crawlos.start_workflow(CRAWLOSSendRecv.test_recv_workflow, "testtopic")
        assert handle.get_workflow_uuid() == dest_uuid

    send_uuid = str("sruuid2")
    with SetWorkflowUUID(send_uuid):
        res = CRAWLOSSendRecv.test_send_workflow(handle.get_workflow_uuid(), "testtopic")
        assert res == dest_uuid

    begin_time = time.time()
    assert handle.get_result() == "test2-test1-test3"
    duration = time.time() - begin_time
    assert duration < 3.0  # Shouldn't take more than 3 seconds to run

    # Events
    wfuuid = str("sendwf1")
    with SetWorkflowUUID(wfuuid):
        CRAWLOSWFEvents.test_setevent_workflow()
    with SetWorkflowUUID(wfuuid):
        CRAWLOSWFEvents.test_setevent_workflow()

    value1 = CRAWLOSWFEvents.test_getevent_workflow(wfuuid, "key1")
    assert value1 == "value1"

    value2 = CRAWLOSWFEvents.test_getevent_workflow(wfuuid, "key2")
    assert value2 == "value2"

    # Run getEvent outside of a workflow
    value1 = CRAWLOS.get_event(wfuuid, "key1")
    assert value1 == "value1"

    value2 = CRAWLOS.get_event(wfuuid, "key2")
    assert value2 == "value2"

    begin_time = time.time()
    value3 = CRAWLOSWFEvents.test_getevent_workflow(wfuuid, "key3")
    assert value3 is None
    duration = time.time() - begin_time
    assert duration < 1  # None is from the event not from the timeout

    CRAWLOS.destroy()


def test_crawlos_singleton_negative() -> None:
    # Initialize singleton
    CRAWLOS.destroy()  # In case of other tests leaving it

    # Simulate an app that does some imports of its own code, then defines CRAWLOS,
    #    then imports more
    from tests.classdefs import CRAWLOSTestClass

    crawlos: CRAWLOS = CRAWLOS(None, default_config())

    # Don't initialize CRAWLOS twice
    with pytest.raises(Exception) as exc_info:
        CRAWLOS(None, None)
    assert "conflicting configuration" in str(exc_info.value)

    # Something should have launched
    with pytest.raises(Exception) as exc_info:
        CRAWLOSTestClass.test_workflow_cls("a", "b")
    assert "launch" in str(exc_info.value)

    CRAWLOS.destroy()


def test_crawlos_atexit_unused() -> None:
    # Run the .py as a separate process
    result = subprocess.run(
        [sys.executable, path.join("tests", "atexit_no_crawlos.py")],
        capture_output=True,
        text=True,
    )

    # Assert that the output contains the warning message
    assert "CRAWLOS exiting with no CRAWLOS in existence" in result.stdout


def test_crawlos_atexit_no_crawlos() -> None:
    # Run the .py as a separate process
    result = subprocess.run(
        [sys.executable, path.join("tests", "atexit_no_ctor.py")],
        capture_output=True,
        text=True,
    )

    # Assert that the output contains the warning message
    assert "CRAWLOS exiting; functions were registered" in result.stdout


def test_crawlos_atexit_no_launch() -> None:
    # Run the .py as a separate process
    result = subprocess.run(
        [sys.executable, path.join("tests", "atexit_no_launch.py")],
        capture_output=True,
        text=True,
    )

    # Assert that the output contains the warning message
    assert "CRAWLOS exists but launch() was not called" in result.stdout
