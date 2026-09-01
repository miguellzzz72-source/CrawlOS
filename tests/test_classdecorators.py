import importlib
import logging
import os
import sys
import threading
import time
import uuid
from types import ModuleType
from typing import Callable, Optional

import pytest
import sqlalchemy as sa

# Public API
from crawlos import CRAWLOS, CRAWLOSConfiguredInstance, Queue, SetWorkflowID

# Private API used because this is a test
from crawlos._context import CRAWLOSContextEnsure, assert_current_crawlos_context
from crawlos._crawlos import _get_or_create_crawlos_registry
from crawlos._crawlos_config import CRAWLOSConfig
from crawlos._error import CRAWLOSException
from tests.conftest import queue_entries_are_cleaned_up, set_workflow_status


def test_required_roles(crawlos: CRAWLOS) -> None:
    @CRAWLOS.required_roles(["user"])
    @CRAWLOS.workflow(name="tfunc")
    def tfunc(var: str) -> str:
        assert assert_current_crawlos_context().assumed_role == "user"
        return var

    with pytest.raises(Exception) as exc_info:
        tfunc("bare-ctx")
    assert (
        str(exc_info.value)
        == "CRAWLOS Error 8: Function tfunc requires a role, but was called in a context without authentication information"
    )

    with CRAWLOSContextEnsure():
        with pytest.raises(Exception) as exc_info:
            tfunc("bare-ctx")
        assert (
            str(exc_info.value)
            == "CRAWLOS Error 8: Function tfunc requires a role, but was called in a context without authentication information"
        )

        ctx = assert_current_crawlos_context()
        ctx.authenticated_roles = ["a", "b", "c"]

        with pytest.raises(Exception) as exc_info:
            tfunc("bare-ctx")
        assert (
            str(exc_info.value)
            == "CRAWLOS Error 8: Function tfunc has required roles, but user is not authenticated for any of them"
        )

        ctx.authenticated_roles = ["a", "b", "c", "user"]
        tfunc("bare-ctx")


def test_required_roles_class(crawlos: CRAWLOS) -> None:
    @CRAWLOS.default_required_roles(["user"])
    class CRAWLOSTestClassRR(CRAWLOSConfiguredInstance):
        def __init__(self) -> None:
            super().__init__("myconfig")

        @CRAWLOS.workflow()
        def test_func_user(self, var: str) -> str:
            assert assert_current_crawlos_context().assumed_role == "user"
            return var

        @CRAWLOS.workflow()
        @CRAWLOS.required_roles(["admin"])
        def test_func_admin(self, var: str) -> str:
            assert assert_current_crawlos_context().assumed_role == "admin"
            return var

        @CRAWLOS.required_roles(["admin"])
        @CRAWLOS.workflow()
        def test_func_admin_r(self, var: str) -> str:
            assert assert_current_crawlos_context().assumed_role == "admin"
            return var

        @classmethod
        @CRAWLOS.workflow()
        def test_func_user_c(cls, var: str) -> str:
            assert assert_current_crawlos_context().assumed_role == "user"
            return var

        @classmethod
        @CRAWLOS.workflow()
        @CRAWLOS.required_roles(["admin"])
        def test_func_admin_c(cls, var: str) -> str:
            assert assert_current_crawlos_context().assumed_role == "admin"
            return var

        @classmethod
        @CRAWLOS.required_roles(["admin"])
        @CRAWLOS.workflow()
        def test_func_admin_r_c(cls, var: str) -> str:
            assert assert_current_crawlos_context().assumed_role == "admin"
            return var

        @staticmethod
        @CRAWLOS.workflow()
        def test_func_user_s(var: str) -> str:
            assert assert_current_crawlos_context().assumed_role == "user"
            return var

        @staticmethod
        @CRAWLOS.workflow()
        @CRAWLOS.required_roles(["admin"])
        def test_func_admin_s(var: str) -> str:
            assert assert_current_crawlos_context().assumed_role == "admin"
            return var

        @staticmethod
        @CRAWLOS.required_roles(["admin"])
        @CRAWLOS.workflow()
        def test_func_admin_r_s(var: str) -> str:
            assert assert_current_crawlos_context().assumed_role == "admin"
            return var

    # This checks that the interception occurs in all methods
    inst = CRAWLOSTestClassRR()
    with pytest.raises(Exception) as exc_info:
        inst.test_func_user("inst-no-ctx")
    assert "CRAWLOS Error 8" in str(exc_info.value)
    with pytest.raises(Exception) as exc_info:
        inst.test_func_admin("inst-no-ctx")
    assert "CRAWLOS Error 8" in str(exc_info.value)
    with pytest.raises(Exception) as exc_info:
        inst.test_func_admin_r("inst-no-ctx")
    assert "CRAWLOS Error 8" in str(exc_info.value)

    with pytest.raises(Exception) as exc_info:
        CRAWLOSTestClassRR.test_func_user_c("class-no-ctx")
    assert "CRAWLOS Error 8" in str(exc_info.value)
    with pytest.raises(Exception) as exc_info:
        CRAWLOSTestClassRR.test_func_admin_c("inst-no-ctx")
    assert "CRAWLOS Error 8" in str(exc_info.value)
    with pytest.raises(Exception) as exc_info:
        CRAWLOSTestClassRR.test_func_admin_r_c("inst-no-ctx")
    assert "CRAWLOS Error 8" in str(exc_info.value)

    with pytest.raises(Exception) as exc_info:
        CRAWLOSTestClassRR.test_func_user_s("class-no-ctx")
    assert "CRAWLOS Error 8" in str(exc_info.value)
    with pytest.raises(Exception) as exc_info:
        CRAWLOSTestClassRR.test_func_admin_s("inst-no-ctx")
    assert "CRAWLOS Error 8" in str(exc_info.value)
    with pytest.raises(Exception) as exc_info:
        CRAWLOSTestClassRR.test_func_admin_r_s("inst-no-ctx")
    assert "CRAWLOS Error 8" in str(exc_info.value)

    with CRAWLOSContextEnsure():
        ctx = assert_current_crawlos_context()
        # Admin is allowed all
        ctx.authenticated_roles = ["user", "admin"]

        inst.test_func_user("inst-no-ctx")
        inst.test_func_admin("inst-no-ctx")
        inst.test_func_admin_r("inst-no-ctx")

        CRAWLOSTestClassRR.test_func_user_c("class-no-ctx")
        CRAWLOSTestClassRR.test_func_admin_c("inst-no-ctx")
        CRAWLOSTestClassRR.test_func_admin_r_c("inst-no-ctx")

        CRAWLOSTestClassRR.test_func_user_s("class-no-ctx")
        CRAWLOSTestClassRR.test_func_admin_s("inst-no-ctx")
        CRAWLOSTestClassRR.test_func_admin_r_s("inst-no-ctx")

        # User is allowed some
        ctx.authenticated_roles = ["user"]

        inst.test_func_user("inst-no-ctx")
        CRAWLOSTestClassRR.test_func_user_c("class-no-ctx")
        CRAWLOSTestClassRR.test_func_user_s("class-no-ctx")

        # But not all...
        with pytest.raises(Exception) as exc_info:
            inst.test_func_admin("inst-no-ctx")
        assert "CRAWLOS Error 8" in str(exc_info.value)
        with pytest.raises(Exception) as exc_info:
            inst.test_func_admin_r("inst-no-ctx")
        assert "CRAWLOS Error 8" in str(exc_info.value)
        with pytest.raises(Exception) as exc_info:
            CRAWLOSTestClassRR.test_func_admin_c("inst-no-ctx")
        assert "CRAWLOS Error 8" in str(exc_info.value)
        with pytest.raises(Exception) as exc_info:
            CRAWLOSTestClassRR.test_func_admin_r_c("inst-no-ctx")
        assert "CRAWLOS Error 8" in str(exc_info.value)
        with pytest.raises(Exception) as exc_info:
            CRAWLOSTestClassRR.test_func_admin_s("inst-no-ctx")
        assert "CRAWLOS Error 8" in str(exc_info.value)
        with pytest.raises(Exception) as exc_info:
            CRAWLOSTestClassRR.test_func_admin_r_s("inst-no-ctx")
        assert "CRAWLOS Error 8" in str(exc_info.value)


# We can put classes in functions to test decorators for now...
def test_simple_workflow_static(crawlos: CRAWLOS) -> None:
    @CRAWLOS.crawlos_class()
    class CRAWLOSTestClassStatic:
        txn_counter: int = 0
        wf_counter: int = 0
        step_counter: int = 0

        @staticmethod
        @CRAWLOS.workflow()
        def test_workflow(var: str, var2: str) -> str:
            CRAWLOSTestClassStatic.wf_counter += 1
            res = CRAWLOSTestClassStatic.test_transaction(var2)
            res2 = CRAWLOSTestClassStatic.test_step(var)
            CRAWLOS.logger.info("I'm test_workflow")
            return res + res2

        @staticmethod
        @CRAWLOS.transaction()
        def test_transaction(var2: str) -> str:
            rows = CRAWLOS.sql_session.execute(sa.text("SELECT 1")).fetchall()
            CRAWLOSTestClassStatic.txn_counter += 1
            CRAWLOS.logger.info("I'm test_transaction")
            return var2 + str(rows[0][0])

        @staticmethod
        @CRAWLOS.step()
        def test_step(var: str) -> str:
            CRAWLOSTestClassStatic.step_counter += 1
            CRAWLOS.logger.info("I'm test_step")
            return var

    assert CRAWLOSTestClassStatic.test_workflow("bob", "bob") == "bob1bob"
    wfh = crawlos.start_workflow(CRAWLOSTestClassStatic.test_workflow, "bob", "bob")
    assert wfh.get_result() == "bob1bob"
    assert CRAWLOSTestClassStatic.txn_counter == 2
    assert CRAWLOSTestClassStatic.wf_counter == 2
    assert CRAWLOSTestClassStatic.step_counter == 2


def test_simple_workflow_class(crawlos: CRAWLOS) -> None:
    @CRAWLOS.crawlos_class()
    class CRAWLOSTestClassClass:
        txn_counter: int = 0
        wf_counter: int = 0
        step_counter: int = 0

        @classmethod
        @CRAWLOS.workflow()
        def test_workflow(cls, var: str, var2: str) -> str:
            CRAWLOSTestClassClass.wf_counter += 1
            res = CRAWLOSTestClassClass.test_transaction(var2)
            res2 = CRAWLOSTestClassClass.test_step(var)
            CRAWLOS.logger.info("I'm test_workflow")
            return res + res2

        @classmethod
        @CRAWLOS.transaction()
        def test_transaction(cls, var2: str) -> str:
            rows = CRAWLOS.sql_session.execute(sa.text("SELECT 1")).fetchall()
            CRAWLOSTestClassClass.txn_counter += 1
            CRAWLOS.logger.info("I'm test_transaction")
            return var2 + str(rows[0][0])

        @classmethod
        @CRAWLOS.step()
        def test_step(cls, var: str) -> str:
            CRAWLOSTestClassClass.step_counter += 1
            CRAWLOS.logger.info("I'm test_step")
            return var

    assert CRAWLOSTestClassClass.test_workflow("bob", "bob") == "bob1bob"
    wfh = crawlos.start_workflow(CRAWLOSTestClassClass.test_workflow, "bob", "bob")
    assert wfh.get_result() == "bob1bob"
    assert CRAWLOSTestClassClass.txn_counter == 2
    assert CRAWLOSTestClassClass.wf_counter == 2
    assert CRAWLOSTestClassClass.step_counter == 2


def test_no_instname(crawlos: CRAWLOS) -> None:
    @CRAWLOS.crawlos_class()
    class CRAWLOSTestClassInst:
        @CRAWLOS.workflow()
        def test_workflow(self) -> str:
            return "Nope"

    with pytest.raises(Exception) as exc_info:
        CRAWLOSTestClassInst().test_workflow()
    assert "Function target appears to be a class instance, but does not have `config_name` set"


def test_simple_workflow_inst(crawlos: CRAWLOS) -> None:
    @CRAWLOS.crawlos_class()
    class CRAWLOSTestClassInst(CRAWLOSConfiguredInstance):
        def __init__(self) -> None:
            super().__init__("bob")
            self.txn_counter: int = 0
            self.wf_counter: int = 0
            self.step_counter: int = 0

        @CRAWLOS.workflow()
        def test_workflow(self, var: str, var2: str) -> str:
            self.wf_counter += 1
            res = self.test_transaction(var2)
            res2 = self.test_step(var)
            CRAWLOS.logger.info("I'm test_workflow")
            return res + res2

        @CRAWLOS.transaction()
        def test_transaction(self, var2: str) -> str:
            rows = CRAWLOS.sql_session.execute(sa.text("SELECT 1")).fetchall()
            self.txn_counter += 1
            CRAWLOS.logger.info("I'm test_transaction")
            return var2 + str(rows[0][0])

        @CRAWLOS.step()
        def test_step(self, var: str) -> str:
            self.step_counter += 1
            CRAWLOS.logger.info("I'm test_step")
            return var

    inst = CRAWLOSTestClassInst()
    assert inst.test_workflow("bob", "bob") == "bob1bob"

    wfh = crawlos.start_workflow(inst.test_workflow, "bob", "bob")
    stati = crawlos.get_workflow_status(wfh.get_workflow_id())
    assert stati
    assert stati.config_name == "bob"
    assert stati.class_name and "CRAWLOSTestClassInst" in stati.class_name
    stat = wfh.get_status()
    assert stat
    assert stat.config_name == "bob"
    assert stat.class_name and "CRAWLOSTestClassInst" in stat.class_name

    assert wfh.get_result() == "bob1bob"
    assert inst.txn_counter == 2
    assert inst.wf_counter == 2
    assert inst.step_counter == 2


def test_forgotten_decorator(crawlos: CRAWLOS) -> None:
    class CRAWLOSTestRegErr(CRAWLOSConfiguredInstance):
        def __init__(self) -> None:
            super().__init__("bob")
            self.txn_counter: int = 0
            self.wf_counter: int = 0
            self.step_counter: int = 0

        @CRAWLOS.workflow()
        def test_workflow1(self) -> str:
            return "Forgot class decorator!"

        @classmethod
        @CRAWLOS.workflow()
        def test_workflow2(cls) -> str:
            return "Forgot class decorator!"

    inst = CRAWLOSTestRegErr()
    with pytest.raises(Exception) as exc_info:
        inst.test_workflow1()
    assert (
        "Function target appears to be a class instance, but is not properly registered"
        in str(exc_info.value)
    )

    with pytest.raises(Exception) as exc_info:
        CRAWLOSTestRegErr.test_workflow2()

    assert (
        "Function target appears to be a class, but is not properly registered"
        in str(exc_info.value)
    )


def test_duplicate_reg(crawlos: CRAWLOS) -> None:
    @CRAWLOS.crawlos_class()
    class CRAWLOSTestRegDup(CRAWLOSConfiguredInstance):
        def __init__(self) -> None:
            super().__init__("bob")

    # Duplicate class registration
    with pytest.raises(Exception) as exc_info:

        @CRAWLOS.crawlos_class()
        class CRAWLOSTestRegDup(CRAWLOSConfiguredInstance):  # type: ignore
            def __init__(self) -> None:
                super().__init__("bob")

    assert (
        "Duplicate type registration for class 'test_duplicate_reg.<locals>.CRAWLOSTestRegDup'"
        == str(exc_info.value)
    )

    # Duplicate instance registration
    inst = CRAWLOSTestRegDup()
    with pytest.raises(Exception) as exc_info:
        inst = CRAWLOSTestRegDup()

    assert (
        "Duplicate instance registration for class 'test_duplicate_reg.<locals>.CRAWLOSTestRegDup' instance 'bob'"
        == str(exc_info.value)
    )

    # There should be no collision when the duplicate class names are in
    # different modules if they're specified with different names.
    from tests import dupname_classdefs1, dupname_classdefsa

    # Two instances of the same class may be registered if they have different
    # instance_name.
    # Duplicate instance registration error still occurs with identical class
    # name and instance_name.
    alice = dupname_classdefs1.CRAWLOSTestRegDup("alice")
    bob = dupname_classdefsa.CRAWLOSTestRegDup("bob")
    bob2 = dupname_classdefs1.CRAWLOSTestRegDup("bob")

    with pytest.raises(Exception) as exc_info:
        bob2 = dupname_classdefs1.CRAWLOSTestRegDup("bob")

    assert (
        "Duplicate instance registration for class 'AnotherCRAWLOSTestRegDup' instance 'bob'"
        == str(exc_info.value)
    )


def test_class_recovery(crawlos: CRAWLOS) -> None:
    exc_cnt: int = 0

    @CRAWLOS.crawlos_class()
    class CRAWLOSTestClassRec:
        @classmethod
        @CRAWLOS.workflow()
        def check_cls(cls, arg1: str) -> str:
            nonlocal exc_cnt
            exc_cnt += 1
            assert arg1 == "arg1"
            assert cls == CRAWLOSTestClassRec
            return "ran"

    with SetWorkflowID("run1"):
        assert "ran" == CRAWLOSTestClassRec.check_cls("arg1")

    assert exc_cnt == 1

    # Starting the completed workflow by ID returns its recorded result
    with SetWorkflowID("run1"):
        handle = CRAWLOS.start_workflow(CRAWLOSTestClassRec.check_cls, "arg1")
    assert handle.get_result() == "ran"
    assert exc_cnt == 1


def test_inst_recovery(crawlos: CRAWLOS) -> None:
    wfid = str(uuid.uuid4())
    exc_cnt: int = 0
    last_inst: Optional["TestClass"] = None

    @CRAWLOS.crawlos_class()
    class TestClass(CRAWLOSConfiguredInstance):
        def __init__(self) -> None:
            super().__init__("test_class")

        @CRAWLOS.workflow()
        def check_inst(self, arg1: str) -> str:
            nonlocal exc_cnt
            nonlocal last_inst
            exc_cnt += 1
            assert arg1 == "arg1"
            last_inst = self
            return "ran2"

    inst = TestClass()
    with SetWorkflowID(wfid):
        assert "ran2" == inst.check_inst("arg1")

    assert exc_cnt == 1
    assert last_inst is inst

    # Starting the completed workflow by ID returns its recorded result
    last_inst = None
    with SetWorkflowID(wfid):
        handle = CRAWLOS.start_workflow(inst.check_inst, "arg1")
    assert handle.get_result() == "ran2"
    assert exc_cnt == 1
    # Workflow has finished so last_inst should be None
    assert last_inst is None

    status = CRAWLOS.retrieve_workflow(wfid).get_status()
    assert status.class_name and "TestClass" in status.class_name
    assert status.config_name == "test_class"


def test_inst_async_recovery(crawlos: CRAWLOS) -> None:
    wfid = str(uuid.uuid4())
    event = threading.Event()

    @CRAWLOS.crawlos_class()
    class TestClass(CRAWLOSConfiguredInstance):

        def __init__(self, multiplier: int) -> None:
            self.multiply: Callable[[int], int] = lambda x: x * multiplier
            super().__init__("test_class")

        @CRAWLOS.workflow()
        def workflow(self, x: int) -> int:
            event.wait()
            return self.multiply(x)

    input = 2
    multiplier = 5
    inst = TestClass(multiplier)

    with SetWorkflowID(wfid):
        orig_handle = CRAWLOS.start_workflow(inst.workflow, input)

    status = orig_handle.get_status()
    assert status.class_name and "TestClass" in status.class_name
    assert status.config_name == "test_class"

    # Recovering the still-running workflow must not double-execute it.
    recovery_handles = CRAWLOS._recover_pending_workflows()
    assert [h.get_workflow_id() for h in recovery_handles] == [wfid]

    event.set()
    assert orig_handle.get_result() == input * multiplier
    assert recovery_handles[0].get_result() == input * multiplier


def test_inst_async_step_recovery(crawlos: CRAWLOS) -> None:
    wfid = str(uuid.uuid4())
    event = threading.Event()

    @CRAWLOS.crawlos_class()
    class TestClass(CRAWLOSConfiguredInstance):

        def __init__(self, multiplier: int) -> None:
            self.multiply: Callable[[int], int] = lambda x: x * multiplier
            super().__init__("test_class")

        @CRAWLOS.step()
        def step(self, x: int) -> int:
            event.wait()
            return self.multiply(x)

    input = 2
    multiplier = 5
    inst = TestClass(multiplier)

    with SetWorkflowID(wfid):
        orig_handle = CRAWLOS.start_workflow(inst.step, input)

    status = orig_handle.get_status()
    assert status.class_name and "TestClass" in status.class_name
    assert status.config_name == "test_class"

    # Recovering the still-running workflow must not double-execute it.
    recovery_handles = CRAWLOS._recover_pending_workflows()
    assert [h.get_workflow_id() for h in recovery_handles] == [wfid]

    event.set()
    assert orig_handle.get_result() == input * multiplier
    assert recovery_handles[0].get_result() == input * multiplier


def test_step_recovery(crawlos: CRAWLOS) -> None:
    wfid = str(uuid.uuid4())
    thread_event = threading.Event()
    blocking_event = threading.Event()
    return_value = None

    @CRAWLOS.crawlos_class()
    class TestClass(CRAWLOSConfiguredInstance):

        def __init__(self, multiplier: int) -> None:
            self.multiply: Callable[[int], int] = lambda x: x * multiplier
            super().__init__("test_class")

        @CRAWLOS.step()
        def step(self, x: int) -> int:
            thread_event.set()
            blocking_event.wait()
            return self.multiply(x)

    input = 2
    multiplier = 5
    inst = TestClass(multiplier)

    # We're testing synchronously calling the step, but need to do so
    # asynchronously. Hence, a thread.
    def call_step() -> None:
        with SetWorkflowID(wfid):
            nonlocal return_value
            return_value = CRAWLOS.start_workflow(inst.step, input).get_result()

    thread = threading.Thread(target=call_step)
    thread.start()
    thread_event.wait()

    status = CRAWLOS.retrieve_workflow(wfid).get_status()
    assert status.class_name and "TestClass" in status.class_name
    assert status.config_name == "test_class"

    # Recovering the still-running workflow must not double-execute it.
    recovery_handles = CRAWLOS._recover_pending_workflows()
    assert [h.get_workflow_id() for h in recovery_handles] == [wfid]

    blocking_event.set()
    thread.join()
    assert return_value == input * multiplier
    assert recovery_handles[0].get_result() == input * multiplier


def test_class_queue_recovery(crawlos: CRAWLOS) -> None:
    step_counter: int = 0
    step_enqueues: int = 0
    queued_steps = 5
    multiplier = 5

    wfid = str(uuid.uuid4())
    CRAWLOS.register_queue("test_queue")

    @CRAWLOS.crawlos_class()
    class TestClass(CRAWLOSConfiguredInstance):
        def __init__(self, multiplier: int) -> None:
            self.multiply: Callable[[int], int] = lambda x: x * multiplier
            super().__init__("test_class")

        @CRAWLOS.workflow()
        def test_workflow(self) -> list[int]:
            nonlocal step_enqueues
            assert CRAWLOS.workflow_id == wfid
            handles = []
            for i in range(queued_steps):
                step_enqueues += 1
                h = CRAWLOS.enqueue_workflow("test_queue", self.test_step, i)
                handles.append(h)
            return [h.get_result() for h in handles]

        @CRAWLOS.step()
        def test_step(self, i: int) -> int:
            nonlocal step_counter
            step_counter += 1
            return self.multiply(i)

    inst = TestClass(multiplier)

    # Start the workflow. Wait for all five steps to start. Verify that they started.
    with SetWorkflowID(wfid):
        original_handle = CRAWLOS.start_workflow(inst.test_workflow)
    original_handle.get_result()
    assert step_counter == 5
    assert step_enqueues == 5

    # Recover the workflow and all children
    for h in CRAWLOS.list_workflows(workflow_id_prefix=wfid):
        set_workflow_status(crawlos._sys_db, h.workflow_id, "PENDING")
    recovery_handles = CRAWLOS._recover_pending_workflows()

    # There should be one handle for the workflow and another for each queued step.
    assert len(recovery_handles) == queued_steps + 1

    # Verify that both the recovered and original workflows complete correctly.
    result = [i * multiplier for i in range(5)]
    for rh in recovery_handles:
        status = rh.get_status()
        assert status.class_name and "TestClass" in status.class_name
        assert status.config_name == "test_class"
        if rh.get_workflow_id() == wfid:
            assert rh.get_result() == result
    assert original_handle.get_result() == result

    # Each step should start twice, once originally and once in recovery.
    assert step_enqueues == 10
    assert step_counter == 5

    # Rerun the workflow. Because each step is complete, none should start again.
    with SetWorkflowID(wfid):
        assert inst.test_workflow() == result
    assert step_enqueues == 10
    assert step_counter == 5

    # Verify all queue entries eventually get cleaned up.
    assert queue_entries_are_cleaned_up(crawlos)


def test_class_static_queue_recovery(crawlos: CRAWLOS) -> None:
    step_counter: int = 0
    step_enqueues: int = 0
    queued_steps = 5

    wfid = str(uuid.uuid4())
    CRAWLOS.register_queue("test_queue")

    @CRAWLOS.crawlos_class()
    class TestClass:
        @staticmethod
        @CRAWLOS.workflow()
        def test_workflow() -> list[int]:
            nonlocal step_enqueues
            assert CRAWLOS.workflow_id == wfid
            handles = []
            for i in range(queued_steps):
                step_enqueues += 1
                h = CRAWLOS.enqueue_workflow("test_queue", TestClass.test_step, i)
                handles.append(h)
            return [h.get_result() for h in handles]

        @staticmethod
        @CRAWLOS.step()
        def test_step(i: int) -> int:
            nonlocal step_counter
            step_counter += 1
            return i

    # Start the workflow. Wait for all five steps to start. Verify that they started.
    with SetWorkflowID(wfid):
        original_handle = CRAWLOS.start_workflow(TestClass.test_workflow)
    original_handle.get_result()

    assert step_enqueues == 5
    assert step_counter == 5

    # Recover the workflow, then resume it.
    for h in CRAWLOS.list_workflows(workflow_id_prefix=wfid):
        set_workflow_status(crawlos._sys_db, h.workflow_id, "PENDING")
    recovery_handles = CRAWLOS._recover_pending_workflows()

    # There should be one handle for the workflow and another for each queued step.
    assert len(recovery_handles) == queued_steps + 1
    # Verify that both the recovered and original workflows complete correctly.
    result = [i for i in range(5)]
    for rh in recovery_handles:
        status = rh.get_status()
        # Class name is not recorded for static methods
        assert status.class_name == None
        assert status.config_name == None
        if rh.get_workflow_id() == wfid:
            assert rh.get_result() == result
    assert original_handle.get_result() == result

    # Each step should start twice, once originally and once in recovery.
    assert step_enqueues == 10
    assert step_counter == 5

    # Rerun the workflow. Because each step is complete, none should start again.
    with SetWorkflowID(wfid):
        assert TestClass.test_workflow() == result
    assert step_enqueues == 10
    assert step_counter == 5

    # Verify all queue entries eventually get cleaned up.
    assert queue_entries_are_cleaned_up(crawlos)


def test_class_classmethod_queue_recovery(crawlos: CRAWLOS) -> None:
    step_counter: int = 0
    step_enqueues: int = 0
    multiplier = 5
    queued_steps = 5

    wfid = str(uuid.uuid4())
    CRAWLOS.register_queue("test_queue")

    @CRAWLOS.crawlos_class()
    class TestClass:
        multiply: Callable[[int], int] = lambda _: 0

        @classmethod
        @CRAWLOS.workflow()
        def test_workflow(cls) -> list[int]:
            nonlocal step_enqueues
            cls.multiply = lambda x: x * multiplier
            assert CRAWLOS.workflow_id == wfid
            handles = []
            for i in range(queued_steps):
                step_enqueues += 1
                h = CRAWLOS.enqueue_workflow("test_queue", TestClass.test_step, i)
                handles.append(h)
            return [h.get_result() for h in handles]

        @classmethod
        @CRAWLOS.step()
        def test_step(cls, i: int) -> int:
            nonlocal step_counter
            step_counter += 1
            return cls.multiply(i)

    # Start the workflow. Wait for all five steps to start. Verify that they started.
    with SetWorkflowID(wfid):
        original_handle = CRAWLOS.start_workflow(TestClass.test_workflow)
    original_handle.get_result()

    assert step_counter == 5
    assert step_enqueues == 5

    # Recover the workflow, then resume it.
    # There should be one handle for the workflow and another for each queued step.
    for h in CRAWLOS.list_workflows(workflow_id_prefix=wfid):
        set_workflow_status(crawlos._sys_db, h.workflow_id, "PENDING")
    recovery_handles = CRAWLOS._recover_pending_workflows()
    assert len(recovery_handles) == queued_steps + 1

    # Verify that both the recovered and original workflows complete correctly.
    result = [i * multiplier for i in range(5)]
    for rh in recovery_handles:
        status = rh.get_status()
        # Class name is recorded for class methods
        assert status.class_name and "TestClass" in status.class_name
        assert status.config_name == None
        if rh.get_workflow_id() == wfid:
            assert rh.get_result() == result
    assert original_handle.get_result() == result
    # Each step should start twice, once originally and once in recovery.
    assert step_enqueues == 10
    assert step_counter == 5

    # Rerun the workflow. Because each step is complete, none should start again.
    with SetWorkflowID(wfid):
        assert TestClass.test_workflow() == result
    assert step_enqueues == 10
    assert step_counter == 5

    # Verify all queue entries eventually get cleaned up.
    assert queue_entries_are_cleaned_up(crawlos)


def test_inst_txn(crawlos: CRAWLOS) -> None:
    wfid = str(uuid.uuid4())

    @CRAWLOS.crawlos_class()
    class TestClass(CRAWLOSConfiguredInstance):

        def __init__(self, multiplier: int) -> None:
            self.multiply: Callable[[int], int] = lambda x: x * multiplier
            super().__init__("test_class")

        @CRAWLOS.transaction()
        def transaction(self, x: int) -> int:
            return self.multiply(x)

    input = 2
    multiplier = 5
    inst = TestClass(multiplier)

    with SetWorkflowID(wfid):
        assert inst.transaction(input) == input * multiplier
    status = CRAWLOS.retrieve_workflow(wfid).get_status()
    assert status.class_name and "TestClass" in status.class_name
    assert status.config_name == "test_class"

    handle = CRAWLOS.start_workflow(inst.transaction, input)
    assert handle.get_result() == input * multiplier
    status = handle.get_status()
    assert status.class_name and "TestClass" in status.class_name
    assert status.config_name == "test_class"


def test_mixed_methods(crawlos: CRAWLOS) -> None:

    @CRAWLOS.crawlos_class()
    class TestClass(CRAWLOSConfiguredInstance):

        def __init__(self, multiplier: int) -> None:
            self.multiply: Callable[[int], int] = lambda x: x * multiplier
            super().__init__("test_class")

        @CRAWLOS.workflow()
        def instance_workflow(self, x: int) -> int:
            return self.multiply(x)

        @classmethod
        @CRAWLOS.workflow()
        def classmethod_workflow(cls, x: int) -> int:
            return x

        @staticmethod
        @CRAWLOS.workflow()
        def staticmethod_workflow(x: int) -> int:
            return x

    input = 2
    multiplier = 5
    inst = TestClass(multiplier)

    handle = CRAWLOS.start_workflow(inst.instance_workflow, input)
    assert handle.get_result() == input * multiplier
    status = handle.get_status()
    assert status.class_name and "TestClass" in status.class_name
    assert status.config_name == "test_class"

    handle = CRAWLOS.start_workflow(inst.classmethod_workflow, input)
    assert handle.get_result() == input
    status = handle.get_status()
    assert status.class_name and "TestClass" in status.class_name
    assert status.config_name == None

    handle = CRAWLOS.start_workflow(inst.staticmethod_workflow, input)
    assert handle.get_result() == input
    status = handle.get_status()
    assert status.class_name == None
    assert status.config_name == None


def test_class_step_without_crawlos(crawlos: CRAWLOS, config: CRAWLOSConfig) -> None:
    CRAWLOS.destroy(destroy_registry=True)

    @CRAWLOS.crawlos_class()
    class TestClass(CRAWLOSConfiguredInstance):
        def __init__(self, x: int) -> None:
            self.x = x
            super().__init__("test")

        @CRAWLOS.step()
        def step(self, x: int) -> int:
            return self.x + x

    input = 5
    inst = TestClass(input)
    assert inst.step(input) == input + input

    CRAWLOS(config=config)

    assert inst.step(input) == input + input

    CRAWLOS.launch()

    assert inst.step(input) == input + input


def test_inst_recovery_missing_instance(
    crawlos: CRAWLOS, config: CRAWLOSConfig, caplog: pytest.LogCaptureFixture
) -> None:
    # Reproduces issue #645: when a recovered instance-method workflow's
    # CRAWLOSConfiguredInstance has not been registered, the lookup raises
    # CRAWLOSWorkflowFunctionNotFoundError, which was swallowed without any log or
    # other indication to the user. The workflow does not run; it must at least
    # be visible in the logs.
    wfid = str(uuid.uuid4())
    CRAWLOS.destroy(destroy_registry=True)
    config["application_version"] = "1.0.0"
    crawlos = CRAWLOS(config=config)

    @CRAWLOS.crawlos_class()
    class TestClass(CRAWLOSConfiguredInstance):
        def __init__(self) -> None:
            super().__init__("test_class")

        @CRAWLOS.workflow()
        def wf(self, x: int) -> int:
            return x

    inst = TestClass()
    CRAWLOS.launch()
    with SetWorkflowID(wfid):
        handle = CRAWLOS.start_workflow(inst.wf, 1)
    assert handle.get_result() == 1

    # Mark the workflow pending so startup recovery will attempt to recover it.
    set_workflow_status(crawlos._sys_db, wfid, "PENDING")

    # Restart CRAWLOS, re-registering the class but NOT creating the instance.
    CRAWLOS.destroy(destroy_registry=True)
    CRAWLOS(config=config)

    @CRAWLOS.crawlos_class()
    class TestClass(CRAWLOSConfiguredInstance):  # type: ignore[no-redef]
        def __init__(self) -> None:
            super().__init__("test_class")

        @CRAWLOS.workflow()
        def wf(self, x: int) -> int:
            return x

    original_propagate = logging.getLogger("crawlos").propagate
    logging.getLogger("crawlos").propagate = True
    caplog.set_level(logging.WARNING, "crawlos")
    try:
        CRAWLOS.launch()
        # Recovery re-enqueues; the queue worker logs the failed lookup on dequeue.
        deadline = time.time() + 5
        while time.time() < deadline:
            if "is not registered" in caplog.text:
                break
            time.sleep(0.1)
    finally:
        logging.getLogger("crawlos").propagate = original_propagate

    assert f"is not registered" in caplog.text
    assert "test_class" in caplog.text


def test_class_with_only_steps(crawlos: CRAWLOS) -> None:

    class StepClass:
        def __init__(self, x: int) -> None:
            self.x = x

        @CRAWLOS.step()
        def step(self, x: int, expr: Callable[[int, int], int]) -> int:
            return expr(self.x, x)

    input = 5
    inst = StepClass(5)

    l = lambda x, y: x + y

    @CRAWLOS.workflow()
    def test_workflow() -> int:
        return inst.step(input, l) + inst.step(input, l)

    handle = CRAWLOS.start_workflow(test_workflow)
    assert handle.get_result() == input * 4

    steps = CRAWLOS.list_workflow_steps(handle.workflow_id)
    assert len(steps) == 2
    assert steps[1]["output"] == steps[1]["output"] == input * 2


def _fresh_import(module_name: str) -> ModuleType:
    """Import a module, re-running its decorators even if it is already cached."""
    sys.modules.pop(module_name, None)
    return importlib.import_module(module_name)


def test_duplicate_workflow_name_across_modules(crawlos: CRAWLOS) -> None:
    """A registered name is the durable identity recovery resolves, so two
    genuinely different functions cannot both claim one."""
    # Imported fresh so the decorators run against this test's registry
    # regardless of what an earlier test already pulled into sys.modules.
    _fresh_import("tests.dupname_workflows1")

    with pytest.raises(CRAWLOSException) as exc_info:
        _fresh_import("tests.dupname_workflowsa")

    assert "duplicated_workflow_name" in str(exc_info.value)
    assert "dupname_workflows1.py" in str(exc_info.value)
    assert "dupname_workflowsa.py" in str(exc_info.value)

    # The first registration is the one that survives -- the guarantee the durable
    # name depends on, and the reason the raise precedes the registry writes.
    registered = _get_or_create_crawlos_registry().workflow_info_map[
        "duplicated_workflow_name"
    ]
    assert getattr(registered, "__wrapped__")(1) == "one:1"


def test_same_file_imported_under_two_names_warns(
    crawlos: CRAWLOS, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One file reached under two module names is a re-registration, not a
    collision: the function objects differ but the code came from one place."""
    caplog.set_level(logging.WARNING, "crawlos")
    monkeypatch.setattr(logging.getLogger("crawlos"), "propagate", True)
    try:
        first = _fresh_import("tests.dupname_workflows1")
        # The same file, reached again as a top-level module: a second, distinct
        # sys.modules entry built from one source file.
        monkeypatch.syspath_prepend(os.path.dirname(__file__))
        second = _fresh_import("dupname_workflows1")

        assert second is not first
        # Identity would wrongly reject this; the shared code origin is what makes
        # it a re-registration.
        assert second.duplicated_workflow_name is not first.duplicated_workflow_name
        assert (
            "Duplicate registration of function 'duplicated_workflow_name'"
            in caplog.text
        )
    finally:
        sys.modules.pop("dupname_workflows1", None)


def test_module_reload_warns(
    crawlos: CRAWLOS, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reloading a module re-runs its decorators against the same source. That is
    a re-registration and must keep warning rather than raise."""
    caplog.set_level(logging.WARNING, "crawlos")
    monkeypatch.setattr(logging.getLogger("crawlos"), "propagate", True)

    module = _fresh_import("tests.dupname_workflows1")
    importlib.reload(module)

    assert (
        "Duplicate registration of function 'duplicated_workflow_name'" in caplog.text
    )


def test_duplicate_step_name_warns(
    crawlos: CRAWLOS, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only workflows are checked. A step's registered function is a library-local
    closure, and the sync and async ones live at different lines of _core.py, so
    comparing their origins would report two CRAWLOS internals as two user functions."""
    caplog.set_level(logging.WARNING, "crawlos")
    monkeypatch.setattr(logging.getLogger("crawlos"), "propagate", True)

    @CRAWLOS.step(name="duplicated_step_name")
    def step_one() -> str:
        return "one"

    @CRAWLOS.step(name="duplicated_step_name")
    async def step_two() -> str:
        return "two"

    assert "Duplicate registration of function 'duplicated_step_name'" in caplog.text
