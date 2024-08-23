from typing import Optional

import pytest
import sqlalchemy as sa

# Public API
from crawlos import CRAWLOS, CRAWLOSConfiguredInstance, SetWorkflowUUID

# Private API used because this is a test
from crawlos.context import CRAWLOSContextEnsure, assert_current_crawlos_context


def test_required_roles(crawlos: CRAWLOS) -> None:
    @crawlos.required_roles(["user"])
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
    @crawlos.default_required_roles(["user"])
    class CRAWLOSTestClassRR(CRAWLOSConfiguredInstance):
        def __init__(self) -> None:
            super().__init__("myconfig", crawlos)

        @crawlos.workflow()
        def test_func_user(self, var: str) -> str:
            assert assert_current_crawlos_context().assumed_role == "user"
            return var

        @crawlos.workflow()
        @crawlos.required_roles(["admin"])
        def test_func_admin(self, var: str) -> str:
            assert assert_current_crawlos_context().assumed_role == "admin"
            return var

        @crawlos.required_roles(["admin"])
        @crawlos.workflow()
        def test_func_admin_r(self, var: str) -> str:
            assert assert_current_crawlos_context().assumed_role == "admin"
            return var

        @classmethod
        @crawlos.workflow()
        def test_func_user_c(cls, var: str) -> str:
            assert assert_current_crawlos_context().assumed_role == "user"
            return var

        @classmethod
        @crawlos.workflow()
        @crawlos.required_roles(["admin"])
        def test_func_admin_c(cls, var: str) -> str:
            assert assert_current_crawlos_context().assumed_role == "admin"
            return var

        @classmethod
        @crawlos.required_roles(["admin"])
        @crawlos.workflow()
        def test_func_admin_r_c(cls, var: str) -> str:
            assert assert_current_crawlos_context().assumed_role == "admin"
            return var

        @staticmethod
        @crawlos.workflow()
        def test_func_user_s(var: str) -> str:
            assert assert_current_crawlos_context().assumed_role == "user"
            return var

        @staticmethod
        @crawlos.workflow()
        @crawlos.required_roles(["admin"])
        def test_func_admin_s(var: str) -> str:
            assert assert_current_crawlos_context().assumed_role == "admin"
            return var

        @staticmethod
        @crawlos.required_roles(["admin"])
        @crawlos.workflow()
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
    class CRAWLOSTestClassStatic:
        txn_counter: int = 0
        wf_counter: int = 0
        comm_counter: int = 0

        @staticmethod
        @crawlos.workflow()
        def test_workflow(var: str, var2: str) -> str:
            CRAWLOSTestClassStatic.wf_counter += 1
            res = CRAWLOSTestClassStatic.test_transaction(var2)
            res2 = CRAWLOSTestClassStatic.test_communicator(var)
            CRAWLOS.logger.info("I'm test_workflow")
            return res + res2

        @staticmethod
        @crawlos.transaction()
        def test_transaction(var2: str) -> str:
            rows = CRAWLOS.sql_session.execute(sa.text("SELECT 1")).fetchall()
            CRAWLOSTestClassStatic.txn_counter += 1
            CRAWLOS.logger.info("I'm test_transaction")
            return var2 + str(rows[0][0])

        @staticmethod
        @crawlos.communicator()
        def test_communicator(var: str) -> str:
            CRAWLOSTestClassStatic.comm_counter += 1
            CRAWLOS.logger.info("I'm test_communicator")
            return var

    assert CRAWLOSTestClassStatic.test_workflow("bob", "bob") == "bob1bob"
    wfh = crawlos.start_workflow(CRAWLOSTestClassStatic.test_workflow, "bob", "bob")
    assert wfh.get_result() == "bob1bob"
    assert CRAWLOSTestClassStatic.txn_counter == 2
    assert CRAWLOSTestClassStatic.wf_counter == 2
    assert CRAWLOSTestClassStatic.comm_counter == 2


def test_simple_workflow_class(crawlos: CRAWLOS) -> None:
    @crawlos.crawlos_class()
    class CRAWLOSTestClassClass:
        txn_counter: int = 0
        wf_counter: int = 0
        comm_counter: int = 0

        @classmethod
        @crawlos.workflow()
        def test_workflow(cls, var: str, var2: str) -> str:
            CRAWLOSTestClassClass.wf_counter += 1
            res = CRAWLOSTestClassClass.test_transaction(var2)
            res2 = CRAWLOSTestClassClass.test_communicator(var)
            CRAWLOS.logger.info("I'm test_workflow")
            return res + res2

        @classmethod
        @crawlos.transaction()
        def test_transaction(cls, var2: str) -> str:
            rows = CRAWLOS.sql_session.execute(sa.text("SELECT 1")).fetchall()
            CRAWLOSTestClassClass.txn_counter += 1
            CRAWLOS.logger.info("I'm test_transaction")
            return var2 + str(rows[0][0])

        @classmethod
        @crawlos.communicator()
        def test_communicator(cls, var: str) -> str:
            CRAWLOSTestClassClass.comm_counter += 1
            CRAWLOS.logger.info("I'm test_communicator")
            return var

    assert CRAWLOSTestClassClass.test_workflow("bob", "bob") == "bob1bob"
    wfh = crawlos.start_workflow(CRAWLOSTestClassClass.test_workflow, "bob", "bob")
    assert wfh.get_result() == "bob1bob"
    assert CRAWLOSTestClassClass.txn_counter == 2
    assert CRAWLOSTestClassClass.wf_counter == 2
    assert CRAWLOSTestClassClass.comm_counter == 2


def test_no_instname(crawlos: CRAWLOS) -> None:
    @crawlos.crawlos_class()
    class CRAWLOSTestClassInst:
        @crawlos.workflow()
        def test_workflow(self) -> str:
            return "Nope"

    with pytest.raises(Exception) as exc_info:
        CRAWLOSTestClassInst().test_workflow()
    assert "Function target appears to be a class instance, but does not have `config_name` set"


def test_simple_workflow_inst(crawlos: CRAWLOS) -> None:
    @crawlos.crawlos_class()
    class CRAWLOSTestClassInst(CRAWLOSConfiguredInstance):
        def __init__(self) -> None:
            super().__init__("bob", crawlos)
            self.txn_counter: int = 0
            self.wf_counter: int = 0
            self.comm_counter: int = 0

        @crawlos.workflow()
        def test_workflow(self, var: str, var2: str) -> str:
            self.wf_counter += 1
            res = self.test_transaction(var2)
            res2 = self.test_communicator(var)
            CRAWLOS.logger.info("I'm test_workflow")
            return res + res2

        @crawlos.transaction()
        def test_transaction(self, var2: str) -> str:
            rows = CRAWLOS.sql_session.execute(sa.text("SELECT 1")).fetchall()
            self.txn_counter += 1
            CRAWLOS.logger.info("I'm test_transaction")
            return var2 + str(rows[0][0])

        @crawlos.communicator()
        def test_communicator(self, var: str) -> str:
            self.comm_counter += 1
            CRAWLOS.logger.info("I'm test_communicator")
            return var

    inst = CRAWLOSTestClassInst()
    assert inst.test_workflow("bob", "bob") == "bob1bob"

    wfh = crawlos.start_workflow(inst.test_workflow, "bob", "bob")
    stati = crawlos.sys_db.get_workflow_status(wfh.get_workflow_uuid())
    assert stati
    assert stati["config_name"] == "bob"
    assert stati["class_name"] == "CRAWLOSTestClassInst"
    stat = wfh.get_status()
    assert stat
    assert stat.config_name == "bob"
    assert stat.class_name == "CRAWLOSTestClassInst"

    assert wfh.get_result() == "bob1bob"
    assert inst.txn_counter == 2
    assert inst.wf_counter == 2
    assert inst.comm_counter == 2


def test_forgotten_decorator(crawlos: CRAWLOS) -> None:
    class CRAWLOSTestRegErr(CRAWLOSConfiguredInstance):
        def __init__(self) -> None:
            super().__init__("bob", crawlos)
            self.txn_counter: int = 0
            self.wf_counter: int = 0
            self.comm_counter: int = 0

        @crawlos.workflow()
        def test_workflow1(self) -> str:
            return "Forgot class decorator!"

        @classmethod
        @crawlos.workflow()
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
    @crawlos.crawlos_class()
    class CRAWLOSTestRegDup(CRAWLOSConfiguredInstance):
        def __init__(self) -> None:
            super().__init__("bob", crawlos)

    # Duplicate class registration
    with pytest.raises(Exception) as exc_info:

        @crawlos.crawlos_class()
        class CRAWLOSTestRegDup(CRAWLOSConfiguredInstance):  # type: ignore
            def __init__(self) -> None:
                super().__init__("bob", crawlos)

    assert "Duplicate type registration for class 'CRAWLOSTestRegDup'" == str(
        exc_info.value
    )

    # Dupliocate instance registration
    inst = CRAWLOSTestRegDup()
    with pytest.raises(Exception) as exc_info:
        inst = CRAWLOSTestRegDup()

    assert (
        "Duplicate instance registration for class 'CRAWLOSTestRegDup' instance 'bob'"
        == str(exc_info.value)
    )


def test_class_recovery(crawlos: CRAWLOS) -> None:
    exc_cnt: int = 0

    @crawlos.crawlos_class()
    class CRAWLOSTestClassRec:
        @classmethod
        @crawlos.workflow()
        def check_cls(cls, arg1: str) -> str:
            nonlocal exc_cnt
            exc_cnt += 1
            assert arg1 == "arg1"
            assert cls == CRAWLOSTestClassRec
            return "ran"

    with SetWorkflowUUID("run1"):
        assert "ran" == CRAWLOSTestClassRec.check_cls("arg1")

    assert exc_cnt == 1

    # Test we can execute the workflow by uuid as recovery would do
    handle = crawlos.execute_workflow_uuid("run1")
    assert handle.get_result() == "ran"
    assert exc_cnt == 2


def test_inst_recovery(crawlos: CRAWLOS) -> None:
    exc_cnt: int = 0
    last_inst: Optional[CRAWLOSTestInstRec] = None

    @crawlos.crawlos_class()
    class CRAWLOSTestInstRec(CRAWLOSConfiguredInstance):
        def __init__(self) -> None:
            super().__init__("bob", crawlos)

        @crawlos.workflow()
        def check_inst(self, arg1: str) -> str:
            nonlocal exc_cnt
            nonlocal last_inst
            exc_cnt += 1
            assert arg1 == "arg1"
            last_inst = self
            return "ran2"

    inst = CRAWLOSTestInstRec()
    with SetWorkflowUUID("run2"):
        assert "ran2" == inst.check_inst("arg1")

    assert exc_cnt == 1
    assert last_inst is inst

    # Test we can execute the workflow by uuid as recovery would do
    last_inst = None
    handle = crawlos.execute_workflow_uuid("run2")
    assert handle.get_result() == "ran2"
    assert exc_cnt == 2
    assert last_inst is inst
