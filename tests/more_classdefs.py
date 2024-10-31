from typing import Optional

import sqlalchemy as sa

# Public API
from crawlos import CRAWLOS, CRAWLOSConfiguredInstance

# Private API used because this is a test
from crawlos._context import assert_current_crawlos_context


@CRAWLOS.crawlos_class()
class CRAWLOSWFEvents:
    @staticmethod
    @CRAWLOS.workflow()
    def test_setevent_workflow() -> None:
        CRAWLOS.set_event("key1", "value1")
        CRAWLOS.set_event("key2", "value2")
        CRAWLOS.set_event("key3", None)

    @staticmethod
    @CRAWLOS.workflow()
    def test_getevent_workflow(
        target_uuid: str, key: str, timeout_seconds: float = 10
    ) -> Optional[str]:
        msg = CRAWLOS.get_event(target_uuid, key, timeout_seconds)
        return str(msg) if msg is not None else None


@CRAWLOS.workflow()
def wfFunc(arg: str) -> str:
    assert CRAWLOS.workflow_id == "wfid"
    return arg + "1"
