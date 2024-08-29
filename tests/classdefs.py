from typing import Optional

import sqlalchemy as sa

# Public API
from crawlos import CRAWLOS, CRAWLOSConfiguredInstance

# Private API used because this is a test
from crawlos.context import assert_current_crawlos_context


@CRAWLOS.crawlos_class()
class CRAWLOSTestClass(CRAWLOSConfiguredInstance):
    txn_counter_c = 0
    wf_counter_c = 0
    comm_counter_c = 0

    def __init__(self) -> None:
        super().__init__("myconfig")
        self.txn_counter: int = 0
        self.wf_counter: int = 0
        self.comm_counter: int = 0

    @classmethod
    @CRAWLOS.workflow()
    def test_workflow_cls(cls, var: str, var2: str) -> str:
        cls.wf_counter_c += 1
        res = CRAWLOSTestClass.test_transaction_cls(var2)
        res2 = CRAWLOSTestClass.test_communicator_cls(var)
        return res + res2

    @classmethod
    @CRAWLOS.transaction()
    def test_transaction_cls(cls, var2: str) -> str:
        rows = CRAWLOS.sql_session.execute(sa.text("SELECT 1")).fetchall()
        cls.txn_counter_c += 1
        return var2 + str(rows[0][0])

    @classmethod
    @CRAWLOS.communicator()
    def test_communicator_cls(cls, var: str) -> str:
        cls.comm_counter_c += 1
        return var

    @CRAWLOS.workflow()
    def test_workflow(self, var: str, var2: str) -> str:
        self.wf_counter += 1
        res = self.test_transaction(var2)
        res2 = self.test_communicator(var)
        return res + res2

    @CRAWLOS.transaction()
    def test_transaction(self, var2: str) -> str:
        rows = CRAWLOS.sql_session.execute(sa.text("SELECT 1")).fetchall()
        self.txn_counter += 1
        return var2 + str(rows[0][0])

    @CRAWLOS.communicator()
    def test_communicator(self, var: str) -> str:
        self.comm_counter += 1
        return var

    @CRAWLOS.workflow()
    @CRAWLOS.required_roles(["admin"])
    def test_func_admin(self, var: str) -> str:
        assert assert_current_crawlos_context().assumed_role == "admin"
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
