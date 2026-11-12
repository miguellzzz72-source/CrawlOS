import json
import threading
import time
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any, Dict, List, Optional, cast

import pytest
import sqlalchemy as sa

from crawlos import (
    CRAWLOS,
    CRAWLOSConfig,
    CRAWLOSPortableJSONSerializer,
    SetWorkflowID,
    WorkflowHandle,
    make_pydantic_args_validator,
    pydantic_args_validator,
)
from crawlos._client import CRAWLOSClient
from crawlos._core import _serialize_exception_for_persistence
from crawlos._error import CRAWLOSQueryTimeoutError
from crawlos._schemas.system_database import SystemSchema
from crawlos._serialization import (
    CRAWLOSDefaultSerializer,
    CRAWLOSPortableJSON,
    PortableWorkflowError,
    Serializer,
    WorkflowSerializationFormat,
    deserialize_exception,
)
from crawlos._sys_db import WorkflowStatusString
from tests.conftest import set_workflow_status


class JsonSerializer(Serializer):
    def serialize(self, data: Any) -> str:
        return json.dumps(data)

    def deserialize(self, serialized_data: str) -> Any:
        return json.loads(serialized_data)

    def name(self) -> Any:
        return "custom_json"


@pytest.mark.parametrize(
    "make_serializer",
    [
        pytest.param(JsonSerializer, id="custom_json"),
        pytest.param(CRAWLOSPortableJSONSerializer, id="portable_json"),
    ],
)
def test_custom_serializer(
    config: CRAWLOSConfig,
    cleanup_test_databases: None,
    make_serializer: Any,
) -> None:

    is_portable = make_serializer is CRAWLOSPortableJSONSerializer

    # Configure CRAWLOS with the chosen serializer
    CRAWLOS.destroy(destroy_registry=True)
    config["serializer"] = make_serializer()
    CRAWLOS(config=config)
    CRAWLOS.launch()

    key = "key"
    val = "val"

    ready_evt = threading.Event()
    send_evt = threading.Event()

    @CRAWLOS.workflow()
    def recv_workflow(input: str) -> Any:
        CRAWLOS.set_event(key, input)
        ready_evt.set()
        send_evt.wait()
        return CRAWLOS.recv()

    # Portable deserialization builds a tuple from positionalArgs; custom
    # JSON deserialization returns a list.
    expected_args = (val,) if is_portable else [val]
    expected_input: dict[str, Any] = {
        "args": expected_args,
        "kwargs": {},
    }

    # Run an enqueued workflow testing workflow communication methods
    CRAWLOS.register_queue("example_queue")
    handle = CRAWLOS.enqueue_workflow("example_queue", recv_workflow, val)
    ready_evt.wait()
    CRAWLOS.send(handle.workflow_id, val)
    send_evt.set()
    assert handle.get_result() == val
    assert handle.get_status().input == expected_input

    # Verify the workflow is correctly stored in the system database
    assert len(CRAWLOS.list_workflows()) == 1
    steps = CRAWLOS.list_workflow_steps(handle.workflow_id)
    assert len(steps) == 3
    assert "setEvent" in steps[0]["function_name"]
    assert "CRAWLOS.recv" in steps[1]["function_name"]
    assert steps[1]["output"] == val

    # Verify the client also supports the same serialization
    client = CRAWLOSClient(
        system_database_url=config["system_database_url"],
        serializer=make_serializer(),
    )
    assert len(client.list_workflows()) == 1
    steps = client.list_workflow_steps(handle.workflow_id)
    assert len(steps) == 3
    assert "setEvent" in steps[0]["function_name"]
    assert "CRAWLOS.recv" in steps[1]["function_name"]
    assert steps[1]["output"] == val
    handle = client.enqueue(
        {"queue_name": "example_queue", "workflow_name": recv_workflow.__qualname__},
        val,
    )
    client.send(handle.workflow_id, val)
    assert handle.get_result() == val

    # A client without an explicit serializer still works:
    #   - for the custom JSON serializer: the client does not know about it,
    #     so it falls back to returning raw strings.
    #   - for the portable JSON serializer: the client recognizes it natively
    #     and deserializes correctly.
    client = CRAWLOSClient(
        system_database_url=config["system_database_url"],
    )
    workflows = client.list_workflows()
    assert len(workflows) == 2
    if is_portable:
        assert workflows[0].input == expected_input
        assert workflows[0].output == val
    else:
        assert cast(str, workflows[0].input) == json.dumps(expected_input)
        assert workflows[0].output == json.dumps(val)

    CRAWLOS.destroy(destroy_registry=True)


def workflow_func(
    s: str,
    x: int,
    o: Dict[str, Any],
    wfid: Optional[str] = None,
) -> str:
    CRAWLOS.set_event("defstat", {"status": "Happy"})
    CRAWLOS.set_event(
        "nstat",
        {"status": "Happy"},
        serialization_type=WorkflowSerializationFormat.NATIVE,
    )
    CRAWLOS.set_event(
        "pstat",
        {"status": "Happy"},
        serialization_type=WorkflowSerializationFormat.PORTABLE,
    )

    CRAWLOS.write_stream("defstream", {"stream": "OhYeah"})
    CRAWLOS.write_stream(
        "nstream",
        {"stream": "OhYeah"},
        serialization_type=WorkflowSerializationFormat.NATIVE,
    )
    CRAWLOS.write_stream(
        "pstream",
        {"stream": "OhYeah"},
        serialization_type=WorkflowSerializationFormat.PORTABLE,
    )

    if wfid is not None:
        CRAWLOS.send(wfid, {"message": "Hello!"}, "default")
        CRAWLOS.send(
            wfid,
            {"message": "Hello!"},
            "native",
            serialization_type=WorkflowSerializationFormat.NATIVE,
        )
        CRAWLOS.send(
            wfid,
            {"message": "Hello!"},
            "portable",
            serialization_type=WorkflowSerializationFormat.PORTABLE,
        )

    r = CRAWLOS.recv("incoming")

    return f"{s}-{x}-{o['k']}:{','.join(o['v'])}@{json.dumps(r)}"


def test_portable_ser(crawlos: CRAWLOS, client: CRAWLOSClient) -> None:
    @CRAWLOS.crawlos_class("workflows")
    class WFTest:
        @staticmethod
        @CRAWLOS.workflow(name="workflowDefault")
        def defSerDefault(
            s: str,
            x: int,
            o: Dict[str, Any],
            wfid: Optional[str] = None,
        ) -> str:
            CRAWLOS.logger.info("defSerDefault was called...")
            return workflow_func(s, x, o, wfid)

        @staticmethod
        @CRAWLOS.workflow(
            name="workflowPortable",
            serialization_type=WorkflowSerializationFormat.PORTABLE,
        )
        def defSerPortable(
            s: str,
            x: int,
            o: Dict[str, Any],
            wfid: Optional[str] = None,
        ) -> str:
            CRAWLOS.logger.info("defSerPortable was called...")
            return workflow_func(s, x, o, wfid)

        @classmethod
        @CRAWLOS.workflow(
            name="workflowPortableCls",
            serialization_type=WorkflowSerializationFormat.PORTABLE,
        )
        def defSerPortableCls(
            cls,
            s: str,
            x: int,
            o: Dict[str, Any],
            wfid: Optional[str] = None,
        ) -> str:
            CRAWLOS.logger.info("defSerPortableCls was called...")
            return workflow_func(s, x, o, wfid)

        @staticmethod
        @CRAWLOS.workflow(
            name="workflowPortableDirect",
            serialization_type=WorkflowSerializationFormat.PORTABLE,
        )
        def defSerPortableDirect() -> str:
            # Sends to itself so the message stays unconsumed and its format can be snooped.
            CRAWLOS.set_event("defstat", {"status": "Happy"})
            CRAWLOS.write_stream("defstream", {"stream": "OhYeah"})
            CRAWLOS.send(CRAWLOS.workflow_id or "", {"message": "Hello!"}, "default")
            return "direct"

        @classmethod
        @CRAWLOS.workflow(name="simpleRecv")
        def recv(cls, topic: str) -> Any:
            return CRAWLOS.recv(topic)

        last_wf_id: str | None = ""

        @staticmethod
        @CRAWLOS.workflow(
            name="workflowPortableError",
            serialization_type=WorkflowSerializationFormat.PORTABLE,
        )
        def defSerError() -> None:
            WFTest.last_wf_id = CRAWLOS.workflow_id
            raise Exception("This is just a plain error")

    CRAWLOS.register_queue("testq")

    def check_wf_ser(wfid: str, ser: str) -> None:
        with crawlos._sys_db.engine.connect() as c:
            result = c.execute(
                sa.select(SystemSchema.workflow_status.c.serialization).where(
                    SystemSchema.workflow_status.c.workflow_uuid == wfid,
                )
            )
            row = result.fetchone()
            assert row is not None
            assert row.serialization == ser

    def check_msg_ser(dstdid: str, topic: str, ser: str) -> None:
        with crawlos._sys_db.engine.connect() as c:
            result = c.execute(
                sa.select(SystemSchema.notifications.c.serialization).where(
                    SystemSchema.notifications.c.destination_uuid == dstdid,
                    SystemSchema.notifications.c.topic == topic,
                )
            )
            row = result.fetchone()
            assert row is not None
            assert row.serialization == ser

    def check_evt_ser(wfid: str, key: str, ser: str) -> None:
        with crawlos._sys_db.engine.connect() as c:
            result = c.execute(
                sa.select(SystemSchema.workflow_events.c.serialization).where(
                    SystemSchema.workflow_events.c.workflow_uuid == wfid,
                    SystemSchema.workflow_events.c.key == key,
                )
            )
            row = result.fetchone()

            assert row is not None

            assert row.serialization == ser

    def check_stream_ser(wfid: str, key: str, ser: str) -> None:
        with crawlos._sys_db.engine.connect() as c:
            result = c.execute(
                sa.select(SystemSchema.streams.c.serialization).where(
                    SystemSchema.streams.c.workflow_uuid == wfid,
                    SystemSchema.streams.c.key == key,
                )
            )
            row = result.fetchone()

            assert row is not None

            assert row.serialization == ser

    # Run WF with default serialization
    # But first, receivers
    drpwfh = CRAWLOS.start_workflow(WFTest.recv, "native")
    wfhd = CRAWLOS.start_workflow(
        WFTest.defSerDefault, "s", 1, {"k": "k", "v": ["v"]}, drpwfh.workflow_id
    )
    CRAWLOS.send(wfhd.workflow_id, "m", "incoming")
    assert CRAWLOS.get_event(wfhd.workflow_id, "defstat") == {"status": "Happy"}
    assert CRAWLOS.get_event(wfhd.workflow_id, "nstat") == {"status": "Happy"}
    assert CRAWLOS.get_event(wfhd.workflow_id, "pstat") == {"status": "Happy"}
    ddread = list(CRAWLOS.read_stream(wfhd.workflow_id, "defstream"))
    assert ddread == [{"stream": "OhYeah"}]
    dnread = list(CRAWLOS.read_stream(wfhd.workflow_id, "nstream"))
    assert dnread == [{"stream": "OhYeah"}]
    dpread = list(CRAWLOS.read_stream(wfhd.workflow_id, "pstream"))
    assert dpread == [{"stream": "OhYeah"}]

    rvd = wfhd.get_result()
    assert rvd == 's-1-k:v@"m"'
    assert drpwfh.get_result() == {"message": "Hello!"}

    # Snoop the DB to make sure serialization format is correct
    # WF
    check_wf_ser(wfhd.workflow_id, CRAWLOSDefaultSerializer.name())
    # Messages
    check_msg_ser(drpwfh.workflow_id, "default", CRAWLOSDefaultSerializer.name())
    # check_msg_ser(drpwfh.workflow_id, 'native', CRAWLOSDefaultSerializer.name()) # This got deleted
    check_msg_ser(drpwfh.workflow_id, "portable", CRAWLOSPortableJSON.name())

    # Events
    check_evt_ser(wfhd.workflow_id, "defstat", CRAWLOSDefaultSerializer.name())
    check_evt_ser(wfhd.workflow_id, "nstat", CRAWLOSDefaultSerializer.name())
    check_evt_ser(wfhd.workflow_id, "pstat", CRAWLOSPortableJSON.name())

    # Streams
    check_stream_ser(wfhd.workflow_id, "defstream", CRAWLOSDefaultSerializer.name())
    check_stream_ser(wfhd.workflow_id, "nstream", CRAWLOSDefaultSerializer.name())
    check_stream_ser(wfhd.workflow_id, "pstream", CRAWLOSPortableJSON.name())

    # Run with portable serialization
    for fmt in ["crawlos", "client", "cclient"]:
        drpwfh = CRAWLOS.start_workflow(WFTest.recv, "portable")
        if fmt == "client":
            wfhd = client.enqueue(
                {
                    "queue_name": "testq",
                    # "class_name": "workflows", # Static does not actually register with the class_name
                    "workflow_name": "workflowPortable",
                    "serialization_type": WorkflowSerializationFormat.PORTABLE,
                },
                "s",
                1,
                {"k": "k", "v": ["v"]},
                drpwfh.workflow_id,
            )
        elif fmt == "cclient":
            wfhd = client.enqueue(
                {
                    "queue_name": "testq",
                    "class_name": "workflows",
                    "workflow_name": "workflowPortableCls",
                    "serialization_type": WorkflowSerializationFormat.PORTABLE,
                },
                "s",
                1,
                {"k": "k", "v": ["v"]},
                drpwfh.workflow_id,
            )
        else:
            wfhd = CRAWLOS.start_workflow(
                WFTest.defSerPortable,
                "s",
                1,
                {"k": "k", "v": ["v"]},
                drpwfh.workflow_id,
            )
        CRAWLOS.send(wfhd.workflow_id, "m", "incoming")
        assert CRAWLOS.get_event(wfhd.workflow_id, "defstat") == {"status": "Happy"}
        assert CRAWLOS.get_event(wfhd.workflow_id, "nstat") == {"status": "Happy"}
        assert CRAWLOS.get_event(wfhd.workflow_id, "pstat") == {"status": "Happy"}
        ddread = list(CRAWLOS.read_stream(wfhd.workflow_id, "defstream"))
        assert ddread == [{"stream": "OhYeah"}]
        dnread = list(CRAWLOS.read_stream(wfhd.workflow_id, "nstream"))
        assert dnread == [{"stream": "OhYeah"}]
        dpread = list(CRAWLOS.read_stream(wfhd.workflow_id, "pstream"))
        assert dpread == [{"stream": "OhYeah"}]

        rvd = wfhd.get_result()
        assert rvd == 's-1-k:v@"m"'
        assert drpwfh.get_result() == {"message": "Hello!"}

        # Snoop the DB to make sure serialization format is correct
        # WF
        check_wf_ser(wfhd.workflow_id, CRAWLOSPortableJSON.name())
        # Messages
        check_msg_ser(drpwfh.workflow_id, "default", CRAWLOSPortableJSON.name())
        check_msg_ser(drpwfh.workflow_id, "native", CRAWLOSDefaultSerializer.name())
        # check_msg_ser(drpwfh.workflow_id, "portable", CRAWLOSPortableJSON.name()) # This got deleted

        # Events
        check_evt_ser(wfhd.workflow_id, "defstat", CRAWLOSPortableJSON.name())
        check_evt_ser(wfhd.workflow_id, "nstat", CRAWLOSDefaultSerializer.name())
        check_evt_ser(wfhd.workflow_id, "pstat", CRAWLOSPortableJSON.name())

        # Streams
        check_stream_ser(wfhd.workflow_id, "defstream", CRAWLOSPortableJSON.name())
        check_stream_ser(wfhd.workflow_id, "nstream", CRAWLOSDefaultSerializer.name())
        check_stream_ser(wfhd.workflow_id, "pstream", CRAWLOSPortableJSON.name())

    # Called directly rather than started or enqueued: the body must write in the declared format
    # too, not just the workflow row. Only start_workflow and the dequeue path used to set it.
    direct_id = str(uuid.uuid4())
    with SetWorkflowID(direct_id):
        assert WFTest.defSerPortableDirect() == "direct"
    check_wf_ser(direct_id, CRAWLOSPortableJSON.name())
    check_evt_ser(direct_id, "defstat", CRAWLOSPortableJSON.name())
    check_stream_ser(direct_id, "defstream", CRAWLOSPortableJSON.name())
    check_msg_ser(direct_id, "default", CRAWLOSPortableJSON.name())

    # Reexecute
    set_workflow_status(crawlos._sys_db, wfhd.workflow_id, "PENDING")
    CRAWLOS._recover_pending_workflows()
    assert CRAWLOS.retrieve_workflow(wfhd.workflow_id).get_result() == 's-1-k:v@"m"'

    # Errors
    with pytest.raises(Exception):
        WFTest.defSerError()
    lwfid = WFTest.last_wf_id
    assert lwfid is not None
    check_wf_ser(lwfid, CRAWLOSPortableJSON.name())
    with pytest.raises(PortableWorkflowError) as ex_info:
        CRAWLOS.retrieve_workflow(lwfid).get_result()
    assert ex_info.value.name == "Exception"
    assert ex_info.value.message == "This is just a plain error"


class _NonJSON:
    def __repr__(self) -> str:
        return "<non-json payload>"


class _AppErrorWithData(ValueError):
    # Module-level (picklable) so the default-serializer get-result path is exercised;
    # the unserializable `data` attribute is what stresses the portable path.
    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.code = 409
        self.data = _NonJSON()  # not portably serializable


def test_portable_error_with_unserializable_data(crawlos: CRAWLOS) -> None:
    """A PORTABLE workflow that raises an exception carrying a non-JSON-serializable
    attribute must still be terminalized as ERROR with the real error recorded.

    Regression for C1: previously ``serialize_exception`` raised inside the error
    handler (``exception_to_workflow_error_data`` embedded the raw attribute, which
    ``_portableify`` could not serialize), so ``update_workflow_outcome`` was never
    called. The workflow was left PENDING, the real error was masked by a TypeError,
    and it re-executed on every recovery.
    """

    captured_id: Dict[str, str] = {}

    @CRAWLOS.workflow(
        name="portableUnserializableErr",
        serialization_type=WorkflowSerializationFormat.PORTABLE,
    )
    def raises_unserializable() -> None:
        assert CRAWLOS.workflow_id is not None
        captured_id["id"] = CRAWLOS.workflow_id
        raise _AppErrorWithData("boom")

    # The caller sees the ORIGINAL error, not a masked serialization TypeError.
    with pytest.raises(_AppErrorWithData):
        raises_unserializable()

    wfid = captured_id["id"]

    # Critical assertion: the workflow is recorded as ERROR, not left PENDING.
    handle: WorkflowHandle[None] = CRAWLOS.retrieve_workflow(wfid)
    assert handle.get_status().status == WorkflowStatusString.ERROR.value

    # The recorded error round-trips: name/message/code preserved, the
    # unserializable attribute degraded to a string instead of crashing.
    with pytest.raises(PortableWorkflowError) as exc_info:
        handle.get_result()
    assert exc_info.value.name == "_AppErrorWithData"
    assert exc_info.value.message == "boom"
    assert exc_info.value.code == 409
    assert isinstance(exc_info.value.data, str)


def test_serialize_exception_for_persistence_broken_str() -> None:
    """The error-persistence fallback must never itself raise, even when the
    exception is BOTH unpicklable AND has a __str__ that raises.

    Regression: the fallback used to build its message with an f-string on the
    raw error (``f"...{error}"``), so a broken ``__str__`` re-raised inside the
    error handler. That skipped ``update_workflow_outcome`` and left the workflow
    PENDING -- the exact failure the fallback exists to prevent. The fallback now
    routes the message through ``_safe_str``.
    """
    from crawlos._core import _serialize_exception_for_persistence

    class _BrokenStrUnpicklable(ValueError):
        def __str__(self) -> str:
            raise RuntimeError("broken __str__")

        def __reduce__(self) -> Any:
            raise TypeError("unpicklable")

    err = _BrokenStrUnpicklable("boom")

    # DEFAULT (pickle) format: serializing the original error fails, so the
    # fallback path runs. It must produce a serialized string, not raise.
    out = _serialize_exception_for_persistence(err, None, CRAWLOSDefaultSerializer)
    assert isinstance(out, str) and out

    # And it round-trips to a readable, generic error naming the original class.
    restored = deserialize_exception(out, None, CRAWLOSDefaultSerializer)
    assert "_BrokenStrUnpicklable" in repr(restored)


def test_query_timeout_error_round_trips() -> None:
    """Regression: without __reduce__, pickle rebuilt this as cls(message) and the
    {:g} format raised, leaving an error row get_result() could never deserialize."""
    for timeout_seconds in (30.0, 0.5):
        err = CRAWLOSQueryTimeoutError(timeout_seconds)
        out = _serialize_exception_for_persistence(err, None, CRAWLOSDefaultSerializer)
        restored = deserialize_exception(out, None, CRAWLOSDefaultSerializer)
        assert isinstance(restored, CRAWLOSQueryTimeoutError)
        assert restored.timeout_seconds == timeout_seconds
        assert str(restored) == str(err)


@pytest.mark.asyncio
async def test_client_send_async_serialization(crawlos: CRAWLOS, client: CRAWLOSClient) -> None:
    @CRAWLOS.workflow()
    async def recv_workflow(topic: str) -> Any:
        return await crawlos.recv_async(topic, timeout_seconds=10)

    def check_msg_ser(dstid: str, topic: str, ser: str) -> None:
        with crawlos._sys_db.engine.connect() as c:
            result = c.execute(
                sa.select(SystemSchema.notifications.c.serialization).where(
                    SystemSchema.notifications.c.destination_uuid == dstid,
                    SystemSchema.notifications.c.topic == topic,
                )
            )
            row = result.fetchone()
            assert row is not None
            assert row.serialization == ser

    # Test default serialization
    dest_default = str(uuid.uuid4())
    with SetWorkflowID(dest_default):
        h_default = await crawlos.start_workflow_async(recv_workflow, "default")
    await client.send_async(dest_default, {"msg": "hello"}, topic="default")
    assert (await h_default.get_result()) == {"msg": "hello"}
    check_msg_ser(dest_default, "default", CRAWLOSDefaultSerializer.name())

    # Test portable serialization
    dest_portable = str(uuid.uuid4())
    with SetWorkflowID(dest_portable):
        h_portable = await crawlos.start_workflow_async(recv_workflow, "portable")
    await client.send_async(
        dest_portable,
        {"msg": "hello"},
        topic="portable",
        serialization_type=WorkflowSerializationFormat.PORTABLE,
    )
    assert (await h_portable.get_result()) == {"msg": "hello"}
    check_msg_ser(dest_portable, "portable", CRAWLOSPortableJSON.name())


def test_client_send_serialization(crawlos: CRAWLOS, client: CRAWLOSClient) -> None:
    @CRAWLOS.workflow()
    def recv_workflow(topic: str) -> Any:
        return CRAWLOS.recv(topic, timeout_seconds=10)

    def check_msg_ser(dstid: str, topic: str, ser: str) -> None:
        with crawlos._sys_db.engine.connect() as c:
            result = c.execute(
                sa.select(SystemSchema.notifications.c.serialization).where(
                    SystemSchema.notifications.c.destination_uuid == dstid,
                    SystemSchema.notifications.c.topic == topic,
                )
            )
            row = result.fetchone()
            assert row is not None
            assert row.serialization == ser

    # Test default serialization
    dest_default = str(uuid.uuid4())
    with SetWorkflowID(dest_default):
        h_default = CRAWLOS.start_workflow(recv_workflow, "default")
    client.send(dest_default, {"msg": "hello"}, topic="default")
    assert h_default.get_result() == {"msg": "hello"}
    check_msg_ser(dest_default, "default", CRAWLOSDefaultSerializer.name())

    # Test portable serialization
    dest_portable = str(uuid.uuid4())
    with SetWorkflowID(dest_portable):
        h_portable = CRAWLOS.start_workflow(recv_workflow, "portable")
    client.send(
        dest_portable,
        {"msg": "hello"},
        topic="portable",
        serialization_type=WorkflowSerializationFormat.PORTABLE,
    )
    assert h_portable.get_result() == {"msg": "hello"}
    check_msg_ser(dest_portable, "portable", CRAWLOSPortableJSON.name())


def test_directinsert_workflows(crawlos: CRAWLOS, skip_with_sharding: None) -> None:
    dburl = crawlos._config["system_database_url"]
    assert dburl is not None
    schema = "crawlos." if dburl.startswith("postgres") else ""

    @CRAWLOS.crawlos_class("workflows")
    class WFTest:
        @classmethod
        @CRAWLOS.workflow(name="workflowPortable")
        def defSerPortable(
            cls,
            s: str,
            x: int,
            o: Dict[str, Any],
            wfid: Optional[str] = None,
        ) -> str:
            CRAWLOS.logger.info("defSerPortable was called...")
            return workflow_func(s, x, o, wfid)

    CRAWLOS.register_queue("testq")

    id = str(uuid.uuid4())
    with crawlos._sys_db.engine.begin() as c:
        c.execute(
            sa.text(
                f"""
            INSERT INTO {schema}workflow_status(
              workflow_uuid,
              name,
              class_name,
              queue_name,
              status,
              inputs,
              created_at,
              serialization
            )
            VALUES (:workflow_uuid, :name, :class_name, :queue_name, :status, :inputs, :created_at, :serialization);
            """
            ),
            {
                "workflow_uuid": id,
                "name": "workflowPortable",
                "class_name": "workflows",
                "queue_name": "testq",
                "status": "ENQUEUED",
                "inputs": json.dumps(
                    {"positionalArgs": ["s", 1, {"k": "k", "v": ["v"]}]},
                    separators=(",", ":"),
                ),
                # milliseconds since epoch
                "created_at": int(time.time() * 1000),
                "serialization": "portable_json",
            },
        )

        c.execute(
            sa.text(
                f"""
            INSERT INTO {schema}notifications(
              destination_uuid,
              topic,
              message,
              serialization
            )
            VALUES (:destination_uuid, :topic, :message, :serialization);
            """
            ),
            {
                "destination_uuid": id,
                "topic": "incoming",
                "message": json.dumps("M"),
                "serialization": "portable_json",
            },
        )

        c.commit()

    wfh: WorkflowHandle[str] = CRAWLOS.retrieve_workflow(id)
    res = wfh.get_result()
    assert res == 's-1-k:v@"M"'


def test_directinsert_invalid_json(crawlos: CRAWLOS, skip_with_sharding: None) -> None:
    """Inserting unparseable JSON into the inputs column should cause an ERROR, not infinite retry."""
    dburl = crawlos._config["system_database_url"]
    assert dburl is not None
    schema = "crawlos." if dburl.startswith("postgres") else ""

    @CRAWLOS.crawlos_class("workflows")
    class WFTest:
        @classmethod
        @CRAWLOS.workflow(name="workflowPortable")
        def defSerPortable(
            cls,
            s: str,
            x: int,
            o: Dict[str, Any],
        ) -> str:
            return f"{s}-{x}"

    CRAWLOS.register_queue("testq_badjson")

    wf_id = str(uuid.uuid4())
    with crawlos._sys_db.engine.begin() as c:
        c.execute(
            sa.text(
                f"""
            INSERT INTO {schema}workflow_status(
              workflow_uuid, name, class_name, queue_name, status,
              inputs, created_at, serialization
            )
            VALUES (:workflow_uuid, :name, :class_name, :queue_name, :status,
                    :inputs, :created_at, :serialization);
            """
            ),
            {
                "workflow_uuid": wf_id,
                "name": "workflowPortable",
                "class_name": "workflows",
                "queue_name": "testq_badjson",
                "status": "ENQUEUED",
                "inputs": "this is not valid json {{{",
                "created_at": int(time.time() * 1000),
                "serialization": "portable_json",
            },
        )
        c.commit()

    wfh: WorkflowHandle[str] = CRAWLOS.retrieve_workflow(wf_id)
    with pytest.raises(PortableWorkflowError) as exc_info:
        wfh.get_result()
    assert "JSONDecodeError" in exc_info.value.name


def test_directinsert_wrong_args(crawlos: CRAWLOS, skip_with_sharding: None) -> None:
    """Inserting valid JSON with wrong argument structure should cause an ERROR."""
    dburl = crawlos._config["system_database_url"]
    assert dburl is not None
    schema = "crawlos." if dburl.startswith("postgres") else ""

    @CRAWLOS.crawlos_class("workflows")
    class WFTest:
        @classmethod
        @CRAWLOS.workflow(name="workflowPortable")
        def defSerPortable(
            cls,
            s: str,
            x: int,
            o: Dict[str, Any],
        ) -> str:
            return f"{s}-{x}-{o['k']}"

    CRAWLOS.register_queue("testq_wrongargs")

    # Test: missing required positional args (only 1 of 3)
    wf_id = str(uuid.uuid4())
    with crawlos._sys_db.engine.begin() as c:
        c.execute(
            sa.text(
                f"""
            INSERT INTO {schema}workflow_status(
              workflow_uuid, name, class_name, queue_name, status,
              inputs, created_at, serialization
            )
            VALUES (:workflow_uuid, :name, :class_name, :queue_name, :status,
                    :inputs, :created_at, :serialization);
            """
            ),
            {
                "workflow_uuid": wf_id,
                "name": "workflowPortable",
                "class_name": "workflows",
                "queue_name": "testq_wrongargs",
                "status": "ENQUEUED",
                "inputs": json.dumps(
                    {"positionalArgs": ["s"]},
                ),
                "created_at": int(time.time() * 1000),
                "serialization": "portable_json",
            },
        )
        c.commit()

    wfh: WorkflowHandle[str] = CRAWLOS.retrieve_workflow(wf_id)
    with pytest.raises(PortableWorkflowError) as exc_info:
        wfh.get_result()

    # The workflow function is missing required arguments
    assert "TypeError" in exc_info.value.name

    # Test: wrong type that causes runtime error (int where dict expected)
    wf_id2 = str(uuid.uuid4())
    with crawlos._sys_db.engine.begin() as c:
        c.execute(
            sa.text(
                f"""
            INSERT INTO {schema}workflow_status(
              workflow_uuid, name, class_name, queue_name, status,
              inputs, created_at, serialization
            )
            VALUES (:workflow_uuid, :name, :class_name, :queue_name, :status,
                    :inputs, :created_at, :serialization);
            """
            ),
            {
                "workflow_uuid": wf_id2,
                "name": "workflowPortable",
                "class_name": "workflows",
                "queue_name": "testq_wrongargs",
                "status": "ENQUEUED",
                "inputs": json.dumps({"positionalArgs": ["s", 1, 42]}),
                "created_at": int(time.time() * 1000),
                "serialization": "portable_json",
            },
        )
        c.commit()

    wfh2: WorkflowHandle[str] = CRAWLOS.retrieve_workflow(wf_id2)
    with pytest.raises(PortableWorkflowError) as exc_info:
        wfh2.get_result()
    # 42['k'] raises TypeError
    assert "TypeError" in exc_info.value.name


def test_directinsert_bogus_notification(crawlos: CRAWLOS, skip_with_sharding: None) -> None:
    """A bogus notification message (unparseable JSON) should cause the receiving
    workflow to fail with ERROR, not hang or retry forever."""
    dburl = crawlos._config["system_database_url"]
    assert dburl is not None
    schema = "crawlos." if dburl.startswith("postgres") else ""

    @CRAWLOS.crawlos_class("workflows")
    class WFTest:
        @classmethod
        @CRAWLOS.workflow(
            name="workflowRecvTest",
            serialization_type=WorkflowSerializationFormat.PORTABLE,
        )
        def recvWorkflow(cls, topic: str) -> Any:
            return CRAWLOS.recv(topic)

    CRAWLOS.register_queue("testq_bogusnotif")

    # Test 1: Unparseable JSON in notification message
    wf_id = str(uuid.uuid4())
    with crawlos._sys_db.engine.begin() as c:
        c.execute(
            sa.text(
                f"""
            INSERT INTO {schema}workflow_status(
              workflow_uuid, name, class_name, queue_name, status,
              inputs, created_at, serialization
            )
            VALUES (:workflow_uuid, :name, :class_name, :queue_name, :status,
                    :inputs, :created_at, :serialization);
            """
            ),
            {
                "workflow_uuid": wf_id,
                "name": "workflowRecvTest",
                "class_name": "workflows",
                "queue_name": "testq_bogusnotif",
                "status": "ENQUEUED",
                "inputs": json.dumps({"positionalArgs": ["incoming"]}),
                "created_at": int(time.time() * 1000),
                "serialization": "portable_json",
            },
        )
        c.execute(
            sa.text(
                f"""
            INSERT INTO {schema}notifications(
              destination_uuid, topic, message, serialization
            )
            VALUES (:destination_uuid, :topic, :message, :serialization);
            """
            ),
            {
                "destination_uuid": wf_id,
                "topic": "incoming",
                "message": "this is not valid json {{{",
                "serialization": "portable_json",
            },
        )
        c.commit()

    wfh: WorkflowHandle[Any] = CRAWLOS.retrieve_workflow(wf_id)
    with pytest.raises(PortableWorkflowError) as exc_info:
        wfh.get_result()
    assert "JSONDecodeError" in exc_info.value.name

    # Test 2: Valid JSON but unexpected structure (object where scalar expected)
    wf_id2 = str(uuid.uuid4())
    with crawlos._sys_db.engine.begin() as c:
        c.execute(
            sa.text(
                f"""
            INSERT INTO {schema}workflow_status(
              workflow_uuid, name, class_name, queue_name, status,
              inputs, created_at, serialization
            )
            VALUES (:workflow_uuid, :name, :class_name, :queue_name, :status,
                    :inputs, :created_at, :serialization);
            """
            ),
            {
                "workflow_uuid": wf_id2,
                "name": "workflowRecvTest",
                "class_name": "workflows",
                "queue_name": "testq_bogusnotif",
                "status": "ENQUEUED",
                "inputs": json.dumps({"positionalArgs": ["incoming2"]}),
                "created_at": int(time.time() * 1000),
                "serialization": "portable_json",
            },
        )
        c.execute(
            sa.text(
                f"""
            INSERT INTO {schema}notifications(
              destination_uuid, topic, message, serialization
            )
            VALUES (:destination_uuid, :topic, :message, :serialization);
            """
            ),
            {
                "destination_uuid": wf_id2,
                "topic": "incoming2",
                "message": json.dumps({"unexpected": "structure"}),
                "serialization": "portable_json",
            },
        )
        c.commit()

    # This should succeed — recv just returns whatever was deserialized,
    # the dict is valid JSON and gets delivered as-is
    wfh2: WorkflowHandle[Any] = CRAWLOS.retrieve_workflow(wf_id2)
    result = wfh2.get_result()
    assert result == {"unexpected": "structure"}


def test_directinsert_with_pydantic_validation(
    crawlos: CRAWLOS, skip_with_sharding: None
) -> None:
    """Pydantic validation catches type mismatches before workflow execution."""
    dburl = crawlos._config["system_database_url"]
    assert dburl is not None
    schema = "crawlos." if dburl.startswith("postgres") else ""

    @CRAWLOS.crawlos_class("workflows")
    class WFTest:
        @classmethod
        @CRAWLOS.workflow(
            name="workflowValidated",
            serialization_type=WorkflowSerializationFormat.PORTABLE,
            validate_args=pydantic_args_validator,
        )
        def validatedWorkflow(
            cls,
            s: str,
            x: int,
            o: Dict[str, Any],
        ) -> str:
            return f"{s}-{x}-{o['k']}"

    CRAWLOS.register_queue("testq_pydantic")

    # Test 1: Valid args should succeed
    wf_id_ok = str(uuid.uuid4())
    with crawlos._sys_db.engine.begin() as c:
        c.execute(
            sa.text(
                f"""
            INSERT INTO {schema}workflow_status(
              workflow_uuid, name, class_name, queue_name, status,
              inputs, created_at, serialization
            )
            VALUES (:workflow_uuid, :name, :class_name, :queue_name, :status,
                    :inputs, :created_at, :serialization);
            """
            ),
            {
                "workflow_uuid": wf_id_ok,
                "name": "workflowValidated",
                "class_name": "workflows",
                "queue_name": "testq_pydantic",
                "status": "ENQUEUED",
                "inputs": json.dumps(
                    {"positionalArgs": ["hello", 42, {"k": "key", "v": ["a", "b"]}]}
                ),
                "created_at": int(time.time() * 1000),
                "serialization": "portable_json",
            },
        )
        c.commit()

    wfh_ok: WorkflowHandle[str] = CRAWLOS.retrieve_workflow(wf_id_ok)
    assert wfh_ok.get_result() == "hello-42-key"

    # Test: enqueue round-trip through the queue with portable serialization
    wfh_enq = CRAWLOS.enqueue_workflow(
        "testq_pydantic", WFTest.validatedWorkflow, "enqueued", 7, {"k": "val"}
    )
    assert wfh_enq.get_result() == "enqueued-7-val"

    # Test 2: String where int expected — pydantic should reject it
    wf_id_bad_type = str(uuid.uuid4())
    with crawlos._sys_db.engine.begin() as c:
        c.execute(
            sa.text(
                f"""
            INSERT INTO {schema}workflow_status(
              workflow_uuid, name, class_name, queue_name, status,
              inputs, created_at, serialization
            )
            VALUES (:workflow_uuid, :name, :class_name, :queue_name, :status,
                    :inputs, :created_at, :serialization);
            """
            ),
            {
                "workflow_uuid": wf_id_bad_type,
                "name": "workflowValidated",
                "class_name": "workflows",
                "queue_name": "testq_pydantic",
                "status": "ENQUEUED",
                "inputs": json.dumps(
                    {"positionalArgs": ["hello", "not_a_number", {"k": "key"}]}
                ),
                "created_at": int(time.time() * 1000),
                "serialization": "portable_json",
            },
        )
        c.commit()

    wfh_bad: WorkflowHandle[str] = CRAWLOS.retrieve_workflow(wf_id_bad_type)
    with pytest.raises(PortableWorkflowError) as exc_info:
        wfh_bad.get_result()
    assert "ValueError" in exc_info.value.name
    assert "validation" in exc_info.value.message.lower()

    # Test 3: Missing required args — pydantic validator should catch it
    wf_id_missing = str(uuid.uuid4())
    with crawlos._sys_db.engine.begin() as c:
        c.execute(
            sa.text(
                f"""
            INSERT INTO {schema}workflow_status(
              workflow_uuid, name, class_name, queue_name, status,
              inputs, created_at, serialization
            )
            VALUES (:workflow_uuid, :name, :class_name, :queue_name, :status,
                    :inputs, :created_at, :serialization);
            """
            ),
            {
                "workflow_uuid": wf_id_missing,
                "name": "workflowValidated",
                "class_name": "workflows",
                "queue_name": "testq_pydantic",
                "status": "ENQUEUED",
                "inputs": json.dumps({"positionalArgs": ["hello"]}),
                "created_at": int(time.time() * 1000),
                "serialization": "portable_json",
            },
        )
        c.commit()

    wfh_missing: WorkflowHandle[str] = CRAWLOS.retrieve_workflow(wf_id_missing)
    with pytest.raises(PortableWorkflowError) as exc_info:
        wfh_missing.get_result()
    assert "ValueError" in exc_info.value.name
    assert "missing" in exc_info.value.message.lower()


def test_portable_datetime_variadic_args(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow(serialization_type=WorkflowSerializationFormat.PORTABLE)
    def variadic(*timestamps: datetime, label: date, **dates: date) -> list[str]:
        assert all(isinstance(value, datetime) for value in timestamps)
        assert isinstance(label, date)
        assert all(isinstance(value, date) for value in dates.values())
        return [value.isoformat() for value in timestamps] + [
            label.isoformat(),
            dates["due"].isoformat(),
        ]

    CRAWLOS.register_queue("portable_dates")
    timestamp = datetime(2026, 1, 20, 14, 0, tzinfo=timezone.utc)
    day = date(2026, 1, 21)
    handle = CRAWLOS.enqueue_workflow(
        "portable_dates", variadic, timestamp, timestamp, timestamp, label=day, due=day
    )
    assert handle.get_result() == [timestamp.isoformat()] * 3 + [day.isoformat()] * 2


def test_portable_optional_datetime_args(crawlos: CRAWLOS) -> None:
    """Optional and union-with-None hints are restored like their plain types."""

    @CRAWLOS.workflow(serialization_type=WorkflowSerializationFormat.PORTABLE)
    def optional_dates(
        start: Optional[datetime],
        end: datetime | None,
        day: Optional[date] = None,
        missing: Optional[datetime] = None,
    ) -> list[str]:
        assert isinstance(start, datetime)
        assert isinstance(end, datetime)
        assert isinstance(day, date) and not isinstance(day, datetime)
        assert missing is None
        return [start.isoformat(), end.isoformat(), day.isoformat()]

    CRAWLOS.register_queue("portable_optional_dates")
    timestamp = datetime(2026, 1, 20, 14, 0, tzinfo=timezone.utc)
    day = date(2026, 1, 21)
    handle = CRAWLOS.enqueue_workflow(
        "portable_optional_dates", optional_dates, timestamp, timestamp, day=day
    )
    assert handle.get_result() == [timestamp.isoformat()] * 2 + [day.isoformat()]


def test_portable_decimal_args(crawlos: CRAWLOS) -> None:
    """Decimal arguments, stored as strings in portable JSON, come back as Decimal."""

    @CRAWLOS.workflow(serialization_type=WorkflowSerializationFormat.PORTABLE)
    def add_amounts(amount: Decimal, fee: Optional[Decimal] = None) -> str:
        assert isinstance(amount, Decimal)
        assert isinstance(fee, Decimal)
        return str(amount + fee)

    CRAWLOS.register_queue("portable_decimals")
    handle = CRAWLOS.enqueue_workflow(
        "portable_decimals", add_amounts, Decimal("10.10"), fee=Decimal("0.20")
    )
    assert handle.get_result() == "10.30"


def test_portable_union_with_str_is_not_coerced(crawlos: CRAWLOS) -> None:
    """A string is a valid value for a union that includes str, so it stays a string."""

    @CRAWLOS.workflow(serialization_type=WorkflowSerializationFormat.PORTABLE)
    def maybe_date(value: datetime | str) -> str:
        assert isinstance(value, str)
        return value

    CRAWLOS.register_queue("portable_union_str")
    handle = CRAWLOS.enqueue_workflow("portable_union_str", maybe_date, "2026-01-20")
    assert handle.get_result() == "2026-01-20"


def test_pydantic_validation_variadic_params(crawlos: CRAWLOS) -> None:
    """*args and **kwargs are optional and validated per value; extra positional
    arguments never go to keyword-only parameters."""

    @CRAWLOS.workflow(validate_args=pydantic_args_validator)
    def variadic(n: int, *rest: Any, **options: Any) -> str:
        return f"{n}-{list(rest)}-{options}"

    @CRAWLOS.workflow(validate_args=pydantic_args_validator)
    def keyword_only(n: int, *rest: Any, flag: str) -> str:
        return f"{n}-{list(rest)}-{flag}"

    @CRAWLOS.workflow(validate_args=pydantic_args_validator)
    def typed(n: int, *rest: int, **options: int) -> str:
        return f"{n}-{list(rest)}-{options}"

    CRAWLOS.register_queue("testq_variadic")

    handle = CRAWLOS.enqueue_workflow("testq_variadic", variadic, 1)
    assert handle.get_result() == "1-[]-{}"
    handle = CRAWLOS.enqueue_workflow("testq_variadic", variadic, 1, "a", "b", k=2)
    assert handle.get_result() == "1-['a', 'b']-{'k': 2}"
    handle = CRAWLOS.enqueue_workflow("testq_variadic", keyword_only, 1, 2, 3, flag="y")
    assert handle.get_result() == "1-[2, 3]-y"

    # Every value collected by *args and **kwargs is validated against its hint.
    handle = CRAWLOS.enqueue_workflow(
        "testq_variadic", cast(Any, typed), 1, "5", "6", a="7"
    )
    assert handle.get_result() == "1-[5, 6]-{'a': 7}"
    bad_rest = CRAWLOS.enqueue_workflow("testq_variadic", cast(Any, typed), 1, "5", "x")
    with pytest.raises(ValueError, match=r"Argument 'rest' \(position 2\)"):
        bad_rest.get_result()
    bad_option = CRAWLOS.enqueue_workflow("testq_variadic", cast(Any, typed), 1, a="x")
    with pytest.raises(ValueError, match="Argument 'a'"):
        bad_option.get_result()

    # The named parameters are still validated.
    bad_type = CRAWLOS.enqueue_workflow("testq_variadic", cast(Any, variadic), "x", 2)
    with pytest.raises(ValueError, match="validation failed"):
        bad_type.get_result()
    missing = CRAWLOS.enqueue_workflow("testq_variadic", cast(Any, variadic), k=2)
    with pytest.raises(ValueError, match="Missing required argument: 'n'"):
        missing.get_result()
    no_flag = CRAWLOS.enqueue_workflow("testq_variadic", cast(Any, keyword_only), 1, 2)
    with pytest.raises(ValueError, match="Missing required argument: 'flag'"):
        no_flag.get_result()

    # A keyword named after a positional-only parameter is collected by **kwargs.
    @CRAWLOS.workflow(validate_args=pydantic_args_validator)
    def positional_only(n: int, /, **options: str) -> str:
        return f"{n}-{options}"

    handle = CRAWLOS.enqueue_workflow("testq_variadic", positional_only, 1, n="x")
    assert handle.get_result() == "1-{'n': 'x'}"
    no_n = CRAWLOS.enqueue_workflow("testq_variadic", cast(Any, positional_only), n="x")
    with pytest.raises(ValueError, match="Missing required argument: 'n'"):
        no_n.get_result()


def test_pydantic_validator_concurrent_first_calls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Concurrent first calls each build the adapters but must not duplicate
    them, or later *args values are validated against the wrong parameter."""
    import pydantic

    real_type_adapter = pydantic.TypeAdapter

    def slow_type_adapter(hint: Any) -> Any:
        time.sleep(0.05)
        return real_type_adapter(hint)

    monkeypatch.setattr(pydantic, "TypeAdapter", slow_type_adapter)

    def variadic(n: int, *rest: str) -> None:
        pass

    validate = make_pydantic_args_validator(variadic)
    errors: list[Exception] = []

    def first_call() -> None:
        try:
            validate((1, "a"), {})
        except Exception as e:
            errors.append(e)

    threads = [threading.Thread(target=first_call) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert errors == []
    assert validate((1, "a", "b"), {}) == ((1, "a", "b"), {})


def test_directinsert_datetime_validation(crawlos: CRAWLOS, skip_with_sharding: None) -> None:
    """JSON has no native date type — pydantic should coerce ISO strings to datetime,
    and reject values that aren't valid date strings."""
    dburl = crawlos._config["system_database_url"]
    assert dburl is not None
    schema = "crawlos." if dburl.startswith("postgres") else ""

    @CRAWLOS.crawlos_class("workflows")
    class WFTest:
        @classmethod
        @CRAWLOS.workflow(
            name="workflowWithDatetime",
            serialization_type=WorkflowSerializationFormat.PORTABLE,
            validate_args=pydantic_args_validator,
        )
        def datetimeWorkflow(
            cls,
            name: str,
            due: datetime,
            tags: List[str],
        ) -> str:
            return f"{name}@{due.isoformat()}#{','.join(tags)}"

    CRAWLOS.register_queue("testq_datetime")

    # Test 1: ISO date string should be coerced to datetime by pydantic
    wf_id_ok = str(uuid.uuid4())
    with crawlos._sys_db.engine.begin() as c:
        c.execute(
            sa.text(
                f"""
            INSERT INTO {schema}workflow_status(
              workflow_uuid, name, class_name, queue_name, status,
              inputs, created_at, serialization
            )
            VALUES (:workflow_uuid, :name, :class_name, :queue_name, :status,
                    :inputs, :created_at, :serialization);
            """
            ),
            {
                "workflow_uuid": wf_id_ok,
                "name": "workflowWithDatetime",
                "class_name": "workflows",
                "queue_name": "testq_datetime",
                "status": "ENQUEUED",
                "inputs": json.dumps(
                    {
                        "positionalArgs": [
                            "task1",
                            "2025-06-15T10:30:00",
                            ["urgent", "review"],
                        ]
                    },
                ),
                "created_at": int(time.time() * 1000),
                "serialization": "portable_json",
            },
        )
        c.commit()

    wfh_ok: WorkflowHandle[str] = CRAWLOS.retrieve_workflow(wf_id_ok)
    result = wfh_ok.get_result()
    assert "task1@2025-06-15T10:30:00" in result
    assert "urgent,review" in result

    # Test: enqueue round-trip with a real datetime object through portable serialization
    dt = datetime(2026, 1, 20, 14, 0, 0)
    wfh_enq = CRAWLOS.enqueue_workflow(
        "testq_datetime", WFTest.datetimeWorkflow, "enqueued", dt, ["live"]
    )
    enq_result = wfh_enq.get_result()
    assert "enqueued@2026-01-20T14:00:00" in enq_result
    assert "live" in enq_result

    # Test 2: Not a valid date string — pydantic should reject it
    wf_id_bad = str(uuid.uuid4())
    with crawlos._sys_db.engine.begin() as c:
        c.execute(
            sa.text(
                f"""
            INSERT INTO {schema}workflow_status(
              workflow_uuid, name, class_name, queue_name, status,
              inputs, created_at, serialization
            )
            VALUES (:workflow_uuid, :name, :class_name, :queue_name, :status,
                    :inputs, :created_at, :serialization);
            """
            ),
            {
                "workflow_uuid": wf_id_bad,
                "name": "workflowWithDatetime",
                "class_name": "workflows",
                "queue_name": "testq_datetime",
                "status": "ENQUEUED",
                "inputs": json.dumps(
                    {
                        "positionalArgs": [
                            "task2",
                            "not-a-date-at-all",
                            ["tag"],
                        ]
                    },
                ),
                "created_at": int(time.time() * 1000),
                "serialization": "portable_json",
            },
        )
        c.commit()

    wfh_bad: WorkflowHandle[str] = CRAWLOS.retrieve_workflow(wf_id_bad)
    with pytest.raises(PortableWorkflowError) as exc_info:
        wfh_bad.get_result()
    assert "ValueError" in exc_info.value.name
    assert "validation" in exc_info.value.message.lower()

    # Test 3: A boolean where datetime expected — should be rejected
    # (Note: pydantic coerces ints to datetime as unix timestamps, which is valid)
    wf_id_bool = str(uuid.uuid4())
    with crawlos._sys_db.engine.begin() as c:
        c.execute(
            sa.text(
                f"""
            INSERT INTO {schema}workflow_status(
              workflow_uuid, name, class_name, queue_name, status,
              inputs, created_at, serialization
            )
            VALUES (:workflow_uuid, :name, :class_name, :queue_name, :status,
                    :inputs, :created_at, :serialization);
            """
            ),
            {
                "workflow_uuid": wf_id_bool,
                "name": "workflowWithDatetime",
                "class_name": "workflows",
                "queue_name": "testq_datetime",
                "status": "ENQUEUED",
                "inputs": json.dumps(
                    {
                        "positionalArgs": [
                            "task3",
                            True,
                            ["tag"],
                        ]
                    },
                ),
                "created_at": int(time.time() * 1000),
                "serialization": "portable_json",
            },
        )
        c.commit()

    wfh_bool: WorkflowHandle[str] = CRAWLOS.retrieve_workflow(wf_id_bool)
    with pytest.raises(PortableWorkflowError) as exc_info:
        wfh_bool.get_result()
    assert "ValueError" in exc_info.value.name


def test_custom_serializer_across_restarts(
    config: CRAWLOSConfig,
    cleanup_test_databases: None,
) -> None:
    """Test that serializer changes across CRAWLOS restarts are handled correctly.

    Phase 1: Run workflows with the default (pickle) serializer.
    Phase 2: Restart with a custom JSON serializer; verify old and new data are readable.
    Phase 3: Restart without the custom serializer; verify old pickle data still works,
             custom-serialized data raises TypeError on hard paths, and safe
             introspection (list_workflows / list_workflow_steps) degrades gracefully.
    """

    class JsonSerializer(Serializer):
        def serialize(self, data: Any) -> str:
            return json.dumps(data)

        def deserialize(self, serialized_data: str) -> Any:
            return json.loads(serialized_data)

        def name(self) -> str:
            return "custom_json"

    # --- DB inspection helpers ---
    def check_wf_ser(engine: sa.Engine, wfid: str, expected_ser: str) -> None:
        with engine.connect() as c:
            row = c.execute(
                sa.select(SystemSchema.workflow_status.c.serialization).where(
                    SystemSchema.workflow_status.c.workflow_uuid == wfid,
                )
            ).fetchone()
            assert row is not None
            assert row.serialization == expected_ser

    def check_evt_ser(
        engine: sa.Engine, wfid: str, key: str, expected_ser: str
    ) -> None:
        with engine.connect() as c:
            row = c.execute(
                sa.select(SystemSchema.workflow_events.c.serialization).where(
                    SystemSchema.workflow_events.c.workflow_uuid == wfid,
                    SystemSchema.workflow_events.c.key == key,
                )
            ).fetchone()
            assert row is not None
            assert row.serialization == expected_ser

    # --- Workflow registration helper ---
    # Must produce the same qualified name each time so retrieve_workflow works
    # across restarts.
    def register_workflows() -> Any:
        @CRAWLOS.workflow(name="ser_restart_workflow")
        def ser_restart_workflow(val: str) -> str:
            step_result = ser_restart_step(val)
            CRAWLOS.set_event("evt_key", {"data": val})
            return f"result_{step_result}"

        @CRAWLOS.step()
        def ser_restart_step(val: str) -> str:
            return val

        return ser_restart_workflow

    sys_db_url = config["system_database_url"]
    assert sys_db_url is not None

    # ======= PHASE 1: Default serializer (py_pickle) =======
    CRAWLOS.destroy(destroy_registry=True)
    crawlos_inst = CRAWLOS(config=config)
    CRAWLOS.launch()
    phase_workflow = register_workflows()

    handle1 = CRAWLOS.start_workflow(phase_workflow, "phase1")
    result1 = handle1.get_result()
    assert result1 == "result_phase1"
    phase1_wfid = handle1.workflow_id

    # Verify DB serialization column
    check_wf_ser(crawlos_inst._sys_db.engine, phase1_wfid, CRAWLOSDefaultSerializer.name())
    check_evt_ser(
        crawlos_inst._sys_db.engine, phase1_wfid, "evt_key", CRAWLOSDefaultSerializer.name()
    )

    # Verify get_event works
    assert CRAWLOS.get_event(phase1_wfid, "evt_key") == {"data": "phase1"}

    # Verify list_workflows returns properly deserialized data
    wfs = CRAWLOS.list_workflows(workflow_ids=[phase1_wfid])
    assert len(wfs) == 1
    assert wfs[0].output == "result_phase1"

    # Verify list_workflow_steps returns step outputs
    steps1 = CRAWLOS.list_workflow_steps(phase1_wfid)
    assert len(steps1) >= 1

    # CRAWLOSClient (default serializer) can also read phase 1 data
    client = CRAWLOSClient(system_database_url=sys_db_url)
    cwfs = client.list_workflows(workflow_ids=[phase1_wfid])
    assert len(cwfs) == 1
    assert cwfs[0].output == "result_phase1"
    assert client.retrieve_workflow(phase1_wfid).get_result() == "result_phase1"
    assert client.get_event(phase1_wfid, "evt_key") == {"data": "phase1"}
    csteps = client.list_workflow_steps(phase1_wfid)
    assert len(csteps) >= 1
    client.destroy()

    CRAWLOS.destroy(destroy_registry=True)

    # ======= PHASE 2: Custom serializer (custom_json) =======
    config["serializer"] = JsonSerializer()
    crawlos_inst = CRAWLOS(config=config)
    CRAWLOS.launch()
    phase_workflow = register_workflows()

    handle2 = CRAWLOS.start_workflow(phase_workflow, "phase2")
    result2 = handle2.get_result()
    assert result2 == "result_phase2"
    phase2_wfid = handle2.workflow_id

    # Verify DB uses custom_json for the new workflow
    check_wf_ser(crawlos_inst._sys_db.engine, phase2_wfid, "custom_json")
    check_evt_ser(crawlos_inst._sys_db.engine, phase2_wfid, "evt_key", "custom_json")

    # Phase 1 data (py_pickle) is still readable because it's a built-in serializer
    assert CRAWLOS.retrieve_workflow(phase1_wfid).get_result() == "result_phase1"
    assert CRAWLOS.get_event(phase1_wfid, "evt_key") == {"data": "phase1"}

    # list_workflows sees both, all properly deserialized
    wfs = CRAWLOS.list_workflows(workflow_ids=[phase1_wfid, phase2_wfid])
    assert len(wfs) == 2
    wf_by_id = {wf.workflow_id: wf for wf in wfs}
    assert wf_by_id[phase1_wfid].output == "result_phase1"
    assert wf_by_id[phase2_wfid].output == "result_phase2"

    # CRAWLOSClient with the custom serializer reads both phases correctly
    client_custom = CRAWLOSClient(
        system_database_url=sys_db_url, serializer=JsonSerializer()
    )
    assert client_custom.retrieve_workflow(phase1_wfid).get_result() == "result_phase1"
    assert client_custom.retrieve_workflow(phase2_wfid).get_result() == "result_phase2"
    assert client_custom.get_event(phase1_wfid, "evt_key") == {"data": "phase1"}
    assert client_custom.get_event(phase2_wfid, "evt_key") == {"data": "phase2"}
    cwfs = client_custom.list_workflows(workflow_ids=[phase1_wfid, phase2_wfid])
    assert len(cwfs) == 2
    cwf_by_id = {wf.workflow_id: wf for wf in cwfs}
    assert cwf_by_id[phase1_wfid].output == "result_phase1"
    assert cwf_by_id[phase2_wfid].output == "result_phase2"
    client_custom.destroy()

    # CRAWLOSClient without the custom serializer: safe paths degrade gracefully
    client_default = CRAWLOSClient(system_database_url=sys_db_url)
    # Phase 1 data still readable (py_pickle is built-in)
    assert client_default.retrieve_workflow(phase1_wfid).get_result() == "result_phase1"
    assert client_default.get_event(phase1_wfid, "evt_key") == {"data": "phase1"}
    # Phase 2 data raises TypeError on hard paths
    with pytest.raises(TypeError, match="custom_json is not available"):
        client_default.retrieve_workflow(phase2_wfid).get_result()
    with pytest.raises(TypeError, match="custom_json is not available"):
        client_default.get_event(phase2_wfid, "evt_key")
    # list_workflows returns raw strings for phase 2 data
    cwfs = client_default.list_workflows(workflow_ids=[phase1_wfid, phase2_wfid])
    assert len(cwfs) == 2
    cwf_by_id = {wf.workflow_id: wf for wf in cwfs}
    assert cwf_by_id[phase1_wfid].output == "result_phase1"
    assert isinstance(cwf_by_id[phase2_wfid].output, str)
    assert cwf_by_id[phase2_wfid].output == json.dumps("result_phase2")
    client_default.destroy()

    CRAWLOS.destroy(destroy_registry=True)

    # ======= PHASE 3: Back to default serializer (custom removed) =======
    config.pop("serializer", None)
    crawlos_inst = CRAWLOS(config=config)
    CRAWLOS.launch()
    phase_workflow = register_workflows()

    # Phase 1 data (py_pickle) still works fine
    assert CRAWLOS.retrieve_workflow(phase1_wfid).get_result() == "result_phase1"
    assert CRAWLOS.get_event(phase1_wfid, "evt_key") == {"data": "phase1"}

    # Phase 2 data (custom_json) raises TypeError on hard deserialization paths
    with pytest.raises(TypeError, match="custom_json is not available"):
        CRAWLOS.retrieve_workflow(phase2_wfid).get_result()

    with pytest.raises(TypeError, match="custom_json is not available"):
        CRAWLOS.get_event(phase2_wfid, "evt_key")

    # Safe introspection paths (list_workflows, list_workflow_steps) don't crash;
    # they fall back to returning raw serialized strings for undeserializable data.
    wfs = CRAWLOS.list_workflows(workflow_ids=[phase1_wfid, phase2_wfid])
    assert len(wfs) == 2
    wf_by_id = {wf.workflow_id: wf for wf in wfs}

    # Phase 1 workflow: properly deserialized
    wf1 = wf_by_id[phase1_wfid]
    assert wf1.output == "result_phase1"

    # Phase 2 workflow: raw string fallback (the JSON-encoded serialized form)
    wf2 = wf_by_id[phase2_wfid]
    assert isinstance(wf2.output, str)
    assert wf2.output == json.dumps("result_phase2")

    # list_workflow_steps also uses safe_deserialize
    steps2 = CRAWLOS.list_workflow_steps(phase2_wfid)
    assert len(steps2) >= 1
    # The step output should be a raw string since custom_json is not available
    assert isinstance(steps2[0]["output"], str)

    # A new workflow in Phase 3 works normally with the default serializer
    handle3 = CRAWLOS.start_workflow(phase_workflow, "phase3")
    assert handle3.get_result() == "result_phase3"
    phase3_wfid = handle3.workflow_id
    check_wf_ser(crawlos_inst._sys_db.engine, phase3_wfid, CRAWLOSDefaultSerializer.name())

    # CRAWLOSClient with the custom serializer can still rescue phase 2 data,
    # even though the CRAWLOS instance itself no longer has the custom serializer.
    client_rescue = CRAWLOSClient(
        system_database_url=sys_db_url, serializer=JsonSerializer()
    )
    assert client_rescue.retrieve_workflow(phase1_wfid).get_result() == "result_phase1"
    assert client_rescue.retrieve_workflow(phase2_wfid).get_result() == "result_phase2"
    assert client_rescue.retrieve_workflow(phase3_wfid).get_result() == "result_phase3"
    assert client_rescue.get_event(phase2_wfid, "evt_key") == {"data": "phase2"}
    cwfs = client_rescue.list_workflows(
        workflow_ids=[phase1_wfid, phase2_wfid, phase3_wfid]
    )
    assert len(cwfs) == 3
    cwf_by_id = {wf.workflow_id: wf for wf in cwfs}
    assert cwf_by_id[phase1_wfid].output == "result_phase1"
    assert cwf_by_id[phase2_wfid].output == "result_phase2"
    assert cwf_by_id[phase3_wfid].output == "result_phase3"
    client_rescue.destroy()

    # CRAWLOSClient without the custom serializer sees the same degradation as CRAWLOS
    client_no_custom = CRAWLOSClient(system_database_url=sys_db_url)
    assert (
        client_no_custom.retrieve_workflow(phase1_wfid).get_result() == "result_phase1"
    )
    assert (
        client_no_custom.retrieve_workflow(phase3_wfid).get_result() == "result_phase3"
    )
    with pytest.raises(TypeError, match="custom_json is not available"):
        client_no_custom.retrieve_workflow(phase2_wfid).get_result()
    # list_workflow_steps via client also degrades gracefully
    csteps2 = client_no_custom.list_workflow_steps(phase2_wfid)
    assert len(csteps2) >= 1
    assert isinstance(csteps2[0]["output"], str)
    client_no_custom.destroy()

    CRAWLOS.destroy(destroy_registry=True)


def test_portable_default_step_error_not_masked(
    config: CRAWLOSConfig,
    cleanup_test_databases: None,
) -> None:
    """
    Test that when using CRAWLOSPortableJSONSerializer as a default, exceptions are
    still properly recorded and propagated, not masked by serialization errors.
    """
    CRAWLOS.destroy(destroy_registry=True)
    config["serializer"] = CRAWLOSPortableJSONSerializer()
    CRAWLOS(config=config)
    CRAWLOS.launch()

    class CustomException(Exception):
        pass

    @CRAWLOS.step()
    def failing_step() -> None:
        raise CustomException("Custom error message")

    @CRAWLOS.workflow()
    def failing_workflow() -> None:
        failing_step()

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        handle = CRAWLOS.start_workflow(failing_workflow)

    # Pre-fix, recording the step exception crashed with
    # `TypeError: Object of type CustomException is not portable JSON serializable`,
    # which then propagated in place of the real error.
    # Post-fix, the original CustomException surfaces unchanged.
    with pytest.raises(CustomException) as exc_info:
        handle.get_result()
    assert str(exc_info.value) == "Custom error message"

    # The exception was durably recorded in portable form, so reading it back
    # from the system DB reconstructs a PortableWorkflowError with the real cause.
    with pytest.raises(PortableWorkflowError) as stored_exc_info:
        CRAWLOS.retrieve_workflow(wfid).get_result()
    assert stored_exc_info.value.name == "CustomException"
    assert stored_exc_info.value.message == "Custom error message"

    CRAWLOS.destroy(destroy_registry=True)
