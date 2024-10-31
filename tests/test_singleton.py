import os
import subprocess
import sys
import time
from os import path

import pytest

# Public API
from crawlos import CRAWLOS, SetWorkflowID, WorkflowHandle

# Private API used because this is a test
from crawlos._context import CRAWLOSContextEnsure, assert_current_crawlos_context
from tests.conftest import default_config


def test_crawlos_singleton(cleanup_test_databases: None) -> None:
    # Initialize singleton
    CRAWLOS.destroy()  # In case of other tests leaving it

    # Simulate an app that does some imports of its own code, then defines CRAWLOS,
    #    then imports more
    from tests.classdefs import CRAWLOSSendRecv, CRAWLOSTestClass, CRAWLOSTestRoles

    crawlos: CRAWLOS = CRAWLOS(config=default_config())

    from tests.more_classdefs import CRAWLOSWFEvents, wfFunc

    CRAWLOS.launch()  # Usually framework (fastapi) does this via lifecycle event

    # Basics
    with SetWorkflowID("wfid"):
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
    stati = CRAWLOS.get_workflow_status(wh.get_workflow_id())
    assert stati
    assert stati.config_name == "myconfig"
    assert stati.class_name == "CRAWLOSTestClass"
    wfhr: WorkflowHandle[str] = CRAWLOS.retrieve_workflow(wh.get_workflow_id())
    assert wfhr.workflow_id == wh.get_workflow_id()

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

    with SetWorkflowID(dest_uuid):
        handle = crawlos.start_workflow(CRAWLOSSendRecv.test_recv_workflow, "testtopic")
        assert handle.get_workflow_id() == dest_uuid

    send_uuid = str("sruuid2")
    with SetWorkflowID(send_uuid):
        res = CRAWLOSSendRecv.test_send_workflow(handle.get_workflow_id(), "testtopic")
        assert res == dest_uuid

    begin_time = time.time()
    assert handle.get_result() == "test2-test1-test3"
    duration = time.time() - begin_time
    assert duration < 3.0

    # Events
    wfuuid = str("sendwf1")
    with SetWorkflowID(wfuuid):
        CRAWLOSWFEvents.test_setevent_workflow()
    with SetWorkflowID(wfuuid):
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


def test_crawlos_singleton_negative(cleanup_test_databases: None) -> None:
    # Initialize singleton
    CRAWLOS.destroy()  # In case of other tests leaving it

    # Simulate an app that does some imports of its own code, then defines CRAWLOS,
    #    then imports more
    from tests.classdefs import CRAWLOSTestClass

    crawlos: CRAWLOS = CRAWLOS(config=default_config())

    # Don't initialize CRAWLOS twice
    with pytest.raises(Exception) as exc_info:
        CRAWLOS(config=default_config())
    assert "conflicting configuration" in str(exc_info.value)

    # Something should have launched
    with pytest.raises(Exception) as exc_info:
        CRAWLOSTestClass.test_workflow_cls("a", "b")
    assert "launch" in str(exc_info.value)

    CRAWLOS.destroy()


config_string = """name: test-app
language: python
database:
  hostname: localhost
  port: 5432
  username: postgres
  password: ${PGPASSWORD}
  app_db_name: crawlostestpy
runtimeConfig:
  start:
    - python3 main.py
application:
  service_url: 'https://service.org'
  service_config:
    port: 80
    user: "user"
    password: "password"
"""


def test_config_before_singleton(cleanup_test_databases: None) -> None:
    # Initialize singleton
    CRAWLOS.destroy()  # In case of other tests leaving it

    # Write the config to a text file for the moment
    with open("crawlos-config.yaml", "w") as file:
        file.write(config_string)

    try:
        # Simulate an app that does some imports of its own code, then defines CRAWLOS,
        #    then imports more
        from tests.classdefs import CRAWLOSTestClass

        x = CRAWLOS.config.get("language")
        assert x == "python"
        y = CRAWLOS.config["language"]
        assert y == "python"
        url = CRAWLOS.config["application"]["service_url"]
        assert url == "https://service.org"
        port = CRAWLOS.config["application"]["service_config"]["port"]
        assert port == 80

        # This is OK, it meant load_config anyway
        crawlos: CRAWLOS = CRAWLOS()

    finally:
        # Initialize singleton
        CRAWLOS.destroy()  # In case of other tests leaving it
        os.remove("crawlos-config.yaml")


def test_config_before_singleton_negative(cleanup_test_databases: None) -> None:
    # Initialize singleton
    CRAWLOS.destroy()  # In case of other tests leaving it

    # Write the config to a text file for the moment
    with open("crawlos-config.yaml", "w") as file:
        file.write(config_string)

    try:
        x = CRAWLOS.config.get("language")
        assert x == "python"

        # Not OK, config already loaded in the default way
        with pytest.raises(Exception) as exc_info:
            CRAWLOS(config=default_config())
        assert "configured multiple" in str(exc_info.value)
    finally:
        CRAWLOS.destroy()
        os.remove("crawlos-config.yaml")


def test_crawlos_atexit_no_crawlos(cleanup_test_databases: None) -> None:
    # Run the .py as a separate process
    result = subprocess.run(
        [sys.executable, path.join("tests", "atexit_no_ctor.py")],
        capture_output=True,
        text=True,
    )

    # Assert that the output contains the warning message
    assert "CRAWLOS exiting; functions were registered" in result.stdout


def test_crawlos_atexit_no_launch(cleanup_test_databases: None) -> None:
    # Run the .py as a separate process
    result = subprocess.run(
        [sys.executable, path.join("tests", "atexit_no_launch.py")],
        capture_output=True,
        text=True,
    )

    # Assert that the output contains the warning message
    assert "CRAWLOS exists but launch() was not called" in result.stdout
