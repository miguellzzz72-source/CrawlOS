import sqlalchemy as sa

# Public API
from crawlos import CRAWLOS, CRAWLOSConfiguredInstance


@CRAWLOS.crawlos_class()
class CRAWLOSTestClass(CRAWLOSConfiguredInstance):
    txn_counter_c = 0
    wf_counter_c = 0
    step_counter_c = 0

    def __init__(self) -> None:
        super().__init__("myconfig")
        self.txn_counter: int = 0
        self.wf_counter: int = 0
        self.step_counter: int = 0

    @classmethod
    @CRAWLOS.workflow()
    def test_workflow_cls(cls, var: str, var2: str) -> str:
        cls.wf_counter_c += 1
        res = CRAWLOSTestClass.test_transaction_cls(var2)
        res2 = CRAWLOSTestClass.test_step_cls(var)
        return res + res2

    @classmethod
    @CRAWLOS.transaction()
    def test_transaction_cls(cls, var2: str) -> str:
        rows = CRAWLOS.sql_session.execute(sa.text("SELECT 1")).fetchall()
        cls.txn_counter_c += 1
        return var2 + str(rows[0][0])

    @classmethod
    @CRAWLOS.step()
    def test_step_cls(cls, var: str) -> str:
        cls.step_counter_c += 1
        return var

    @CRAWLOS.workflow()
    def test_workflow(self, var: str, var2: str) -> str:
        self.wf_counter += 1
        res = self.test_transaction(var2)
        res2 = self.test_step(var)
        return res + res2

    @CRAWLOS.transaction()
    def test_transaction(self, var2: str) -> str:
        rows = CRAWLOS.sql_session.execute(sa.text("SELECT 1")).fetchall()
        self.txn_counter += 1
        return var2 + str(rows[0][0])

    @CRAWLOS.step()
    def test_step(self, var: str) -> str:
        self.step_counter += 1
        return var

    @CRAWLOS.workflow()
    @CRAWLOS.required_roles(["admin"])
    def test_func_admin(self, var: str) -> str:
        assert CRAWLOS.assumed_role == "admin"
        return self.config_name + ":" + var


@CRAWLOS.default_required_roles(["user"])
class CRAWLOSTestRoles(CRAWLOSConfiguredInstance):
    @staticmethod
    @CRAWLOS.workflow()
    def greetfunc(name: str) -> str:
        return f"Hello {name}"


@CRAWLOS.crawlos_class()
class CRAWLOSSendRecv:
    send_counter: int = 0
    recv_counter: int = 0

    @staticmethod
    @CRAWLOS.workflow()
    def test_send_workflow(dest_uuid: str, topic: str) -> str:
        CRAWLOS.send(dest_uuid, "test1")
        CRAWLOS.send(dest_uuid, "test2", topic=topic)
        CRAWLOS.send(dest_uuid, "test3")
        CRAWLOSSendRecv.send_counter += 1
        return dest_uuid

    @staticmethod
    @CRAWLOS.workflow()
    def test_recv_workflow(topic: str) -> str:
        msg1 = CRAWLOS.recv(topic, timeout_seconds=10)
        msg2 = CRAWLOS.recv(timeout_seconds=10)
        msg3 = CRAWLOS.recv(timeout_seconds=10)
        CRAWLOSSendRecv.recv_counter += 1
        return "-".join([str(msg1), str(msg2), str(msg3)])


class CRAWLOSTestWrapperMethods:
    # Test that we can register methods from within the __init__ function of a non-CRAWLOS class
    # This allows us to give dynamic names to the methods if needed

    def __init__(self, name: str) -> None:
        self.wf_counter: int = 0
        self.step_counter: int = 0
        self.txn_counter: int = 0

        self.name = name
        assert self.name is not None

        @CRAWLOS.step(name=f"{self.name}_test_step")
        def wrapped_test_step(var: str) -> str:
            self.step_counter += 1
            return var

        @CRAWLOS.transaction(name=f"{self.name}_test_transaction")
        def wrapped_test_transaction(var2: str) -> str:
            rows = CRAWLOS.sql_session.execute(sa.text("SELECT 1")).fetchall()
            self.txn_counter += 1
            return var2 + str(rows[0][0])

        @CRAWLOS.workflow(name=f"{self.name}_test_workflow")
        def wrapped_test_workflow(var: str, var2: str) -> str:
            self.wf_counter += 1
            res = wrapped_test_transaction(var2)
            res2 = wrapped_test_step(var)
            return res + res2

        self.test_workflow = wrapped_test_workflow
