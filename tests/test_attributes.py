import pickle
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Optional

import pytest
import sqlalchemy as sa

from crawlos import (
    CRAWLOS,
    CRAWLOSClient,
    Debouncer,
    EnqueueOptions,
    SetWorkflowAttributes,
    SetWorkflowID,
    WorkflowHandle,
)
from crawlos._error import (
    CRAWLOSException,
    CRAWLOSNonExistentWorkflowError,
    CRAWLOSNonExistentWorkflowsError,
)
from tests.conftest import using_sqlite


def test_attributes_direct_invocation(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def child_workflow() -> str:
        assert CRAWLOS.workflow_id is not None
        return CRAWLOS.workflow_id

    @CRAWLOS.workflow()
    def parent_workflow() -> str:
        return child_workflow()

    wfid = str(uuid.uuid4())
    attributes = {"customer": "acme", "tier": 3}
    with SetWorkflowAttributes(attributes):
        with SetWorkflowID(wfid):
            child_id = parent_workflow()

    status = CRAWLOS.list_workflows(workflow_ids=[wfid])[0]
    assert status.attributes == attributes

    # Child workflows do not inherit their parent's attributes
    child_status = CRAWLOS.list_workflows(workflow_ids=[child_id])[0]
    assert child_status.attributes is None

    # Workflows started outside the block have no attributes
    wfid_no_attrs = str(uuid.uuid4())
    with SetWorkflowID(wfid_no_attrs):
        parent_workflow()
    assert CRAWLOS.list_workflows(workflow_ids=[wfid_no_attrs])[0].attributes is None


def test_attributes_start_workflow(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def noop_workflow() -> None:
        return None

    # Nested blocks override and restore attributes
    with SetWorkflowAttributes({"region": "us-east-1"}):
        with SetWorkflowAttributes({"region": "eu-west-1"}):
            inner_handle = CRAWLOS.start_workflow(noop_workflow)
        outer_handle = CRAWLOS.start_workflow(noop_workflow)

    inner_handle.get_result()
    outer_handle.get_result()
    assert inner_handle.get_status().attributes == {"region": "eu-west-1"}
    assert outer_handle.get_status().attributes == {"region": "us-east-1"}


def test_attributes_enqueue(crawlos: CRAWLOS) -> None:
    queue = CRAWLOS.register_queue("test_attributes_queue")

    @CRAWLOS.workflow()
    def queued_workflow(x: int) -> int:
        return x

    with SetWorkflowAttributes({"source": "queue"}):
        handle = queue.enqueue(queued_workflow, 5)
    assert handle.get_result() == 5
    assert handle.get_status().attributes == {"source": "queue"}


def test_attributes_fork(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def forkable_workflow() -> None:
        return None

    wfid = str(uuid.uuid4())
    attributes = {"customer": "acme"}
    with SetWorkflowAttributes(attributes):
        with SetWorkflowID(wfid):
            forkable_workflow()

    forked_handle = CRAWLOS.fork_workflow(wfid, 1)
    forked_handle.get_result()
    assert forked_handle.get_status().attributes == attributes


def test_attributes_client(client: CRAWLOSClient, crawlos: CRAWLOS) -> None:
    # Enqueue to a queue nothing consumes; the workflow stays ENQUEUED, which
    # is enough to check the attributes recorded at creation.
    options: EnqueueOptions = {
        "queue_name": "unconsumed_queue",
        "workflow_name": "client_workflow",
        "attributes": {"source": "client"},
    }
    handle: WorkflowHandle[Any] = client.enqueue(options, 1)
    assert handle.get_status().attributes == {"source": "client"}


def test_attributes_list_filter(crawlos: CRAWLOS, skip_with_sqlite: None) -> None:
    @CRAWLOS.workflow()
    def attr_workflow() -> None:
        return None

    with SetWorkflowAttributes(
        {"customer": "acme", "tier": 1, "beta": True, "note": None}
    ):
        h1 = CRAWLOS.start_workflow(attr_workflow)
    with SetWorkflowAttributes(
        {"customer": "bigco", "tier": 2, "meta": {"region": "us-east-1"}}
    ):
        h2 = CRAWLOS.start_workflow(attr_workflow)
    h1.get_result()
    h2.get_result()

    def matched_ids(**kwargs: Any) -> set[str]:
        return {s.workflow_id for s in CRAWLOS.list_workflows(**kwargs)}

    # Single key
    assert matched_ids(attributes={"customer": "acme"}) == {h1.workflow_id}
    # Multiple keys AND together
    assert matched_ids(attributes={"customer": "bigco", "tier": 2}) == {h2.workflow_id}
    # Value mismatch on one key matches nothing
    assert matched_ids(attributes={"customer": "acme", "tier": 2}) == set()
    # Non-string value types
    assert matched_ids(attributes={"tier": 1}) == {h1.workflow_id}
    assert matched_ids(attributes={"beta": True}) == {h1.workflow_id}
    assert matched_ids(attributes={"note": None}) == {h1.workflow_id}
    assert matched_ids(attributes={"meta": {"region": "us-east-1"}}) == {h2.workflow_id}
    # Composes with other filters
    assert matched_ids(attributes={"tier": 1}, workflow_ids=[h2.workflow_id]) == set()
    # Workflows without attributes never match
    assert matched_ids(attributes={"missing": "key"}) == set()


def test_attributes_list_queued(crawlos: CRAWLOS, skip_with_sqlite: None) -> None:
    start_event = threading.Event()
    blocking_event = threading.Event()

    queue = CRAWLOS.register_queue("attr_filter_queue")

    @CRAWLOS.workflow()
    def blocking_workflow() -> None:
        start_event.set()
        blocking_event.wait()

    with SetWorkflowAttributes({"side": "queued"}):
        handle = queue.enqueue(blocking_workflow)
    start_event.wait()

    statuses = CRAWLOS.list_queued_workflows(attributes={"side": "queued"})
    assert [s.workflow_id for s in statuses] == [handle.workflow_id]
    assert CRAWLOS.list_queued_workflows(attributes={"side": "other"}) == []

    blocking_event.set()
    handle.get_result()


@pytest.mark.asyncio
async def test_attributes_list_async(crawlos: CRAWLOS, skip_with_sqlite: None) -> None:
    start_event = threading.Event()
    blocking_event = threading.Event()

    queue = await CRAWLOS.register_queue_async("attr_filter_queue_async")

    @CRAWLOS.workflow()
    def blocking_workflow() -> None:
        start_event.set()
        blocking_event.wait()

    with SetWorkflowAttributes({"side": "async"}):
        handle = queue.enqueue(blocking_workflow)
    start_event.wait()

    statuses = await CRAWLOS.list_workflows_async(attributes={"side": "async"})
    assert [s.workflow_id for s in statuses] == [handle.workflow_id]
    queued = await CRAWLOS.list_queued_workflows_async(attributes={"side": "async"})
    assert [s.workflow_id for s in queued] == [handle.workflow_id]
    assert await CRAWLOS.list_workflows_async(attributes={"side": "other"}) == []

    blocking_event.set()
    handle.get_result()


def test_attributes_client_list(
    client: CRAWLOSClient, crawlos: CRAWLOS, skip_with_sqlite: None
) -> None:
    options: EnqueueOptions = {
        "queue_name": "unconsumed_queue",
        "workflow_name": "client_workflow",
        "attributes": {"source": "client", "n": 1},
    }
    h1: WorkflowHandle[Any] = client.enqueue(options, 1)
    options["attributes"] = {"source": "client", "n": 2}
    h2: WorkflowHandle[Any] = client.enqueue(options, 2)

    statuses = client.list_workflows(attributes={"source": "client"})
    assert {s.workflow_id for s in statuses} == {h1.workflow_id, h2.workflow_id}
    queued = client.list_queued_workflows(attributes={"n": 2})
    assert [s.workflow_id for s in queued] == [h2.workflow_id]


@pytest.mark.asyncio
async def test_attributes_client_list_async(
    client: CRAWLOSClient, crawlos: CRAWLOS, skip_with_sqlite: None
) -> None:
    options: EnqueueOptions = {
        "queue_name": "unconsumed_queue",
        "workflow_name": "client_workflow",
        "attributes": {"source": "client_async", "n": 1},
    }
    h1: WorkflowHandle[Any] = client.enqueue(options, 1)
    options["attributes"] = {"source": "client_async", "n": 2}
    h2: WorkflowHandle[Any] = client.enqueue(options, 2)

    statuses = await client.list_workflows_async(attributes={"source": "client_async"})
    assert {s.workflow_id for s in statuses} == {h1.workflow_id, h2.workflow_id}
    queued = await client.list_queued_workflows_async(attributes={"n": 1})
    assert [s.workflow_id for s in queued] == [h1.workflow_id]


def test_attributes_filter_unsupported_sqlite(crawlos: CRAWLOS) -> None:
    if not using_sqlite():
        pytest.skip("Tests the SQLite-only error path")
    with pytest.raises(CRAWLOSException, match="not supported on SQLite"):
        CRAWLOS.list_workflows(attributes={"customer": "acme"})


def test_attributes_validation() -> None:
    # A non-dict is rejected
    with pytest.raises(Exception, match="must be a dict"):
        SetWorkflowAttributes(["not", "a", "dict"])  # type: ignore[arg-type]

    # A dict holding a non-JSON-serializable value is rejected up front
    with pytest.raises(Exception, match="must be JSON-serializable"):
        SetWorkflowAttributes({"obj": object()})

    # None and JSON-serializable dicts are accepted
    SetWorkflowAttributes(None)
    SetWorkflowAttributes({"a": 1, "b": [1, 2], "c": {"d": None}})


def test_update_workflow_attributes(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def noop_workflow() -> None:
        return None

    wfid = str(uuid.uuid4())
    with SetWorkflowAttributes({"customer": "acme", "tier": 1}):
        with SetWorkflowID(wfid):
            noop_workflow()
    assert CRAWLOS.list_workflows(workflow_ids=[wfid])[0].attributes == {
        "customer": "acme",
        "tier": 1,
    }

    # Replacing the attributes overwrites the whole dict
    CRAWLOS.update_workflow_attributes(wfid, {"customer": "acme", "tier": 2})
    assert CRAWLOS.list_workflows(workflow_ids=[wfid])[0].attributes == {
        "customer": "acme",
        "tier": 2,
    }

    # Merge keeps unrelated keys, replaces matching keys, and is shallow.
    CRAWLOS.update_workflow_attributes(
        wfid, {"tier": 3, "nested": {"old": 1}, "nullable": None}, merge=True
    )
    CRAWLOS.update_workflow_attributes(wfid, {"nested": {"new": 2}, "a.b": 1}, merge=True)
    assert CRAWLOS.list_workflows(workflow_ids=[wfid])[0].attributes == {
        "customer": "acme",
        "tier": 3,
        "nested": {"new": 2},
        "nullable": None,
        "a.b": 1,
    }

    # Keys that need escaping in JSON paths, and values of every JSON type
    special = {
        "a[0]": 1,
        "$": 2,
        "a b": 3,
        "a'b": 4,
        "a\\b": 5,
        "é": 6,
        "日本": 7,
        "": 8,
        "list": [1, "two", None],
        "float": 1.5,
        "bool": False,
        "text": 'it\'s "quoted"',
    }
    CRAWLOS.update_workflow_attributes(wfid, special, merge=True)
    CRAWLOS.update_workflow_attributes(wfid, {"é": "again", "a[0]": None}, merge=True)
    expected = {
        "customer": "acme",
        "tier": 3,
        "nested": {"new": 2},
        "nullable": None,
        "a.b": 1,
        **special,
        "é": "again",
        "a[0]": None,
    }
    assert CRAWLOS.list_workflows(workflow_ids=[wfid])[0].attributes == expected

    # Merging an empty dict changes nothing
    CRAWLOS.update_workflow_attributes(wfid, {}, merge=True)
    assert CRAWLOS.list_workflows(workflow_ids=[wfid])[0].attributes == expected

    # A workflow that started without attributes can have them set
    wfid_no_attrs = str(uuid.uuid4())
    with SetWorkflowID(wfid_no_attrs):
        noop_workflow()
    assert CRAWLOS.list_workflows(workflow_ids=[wfid_no_attrs])[0].attributes is None
    CRAWLOS.update_workflow_attributes(wfid_no_attrs, {"added": "later"})
    assert CRAWLOS.list_workflows(workflow_ids=[wfid_no_attrs])[0].attributes == {
        "added": "later"
    }

    CRAWLOS.update_workflow_attributes(wfid_no_attrs, None)
    CRAWLOS.update_workflow_attributes(wfid_no_attrs, {"merged": True}, merge=True)
    assert CRAWLOS.list_workflows(workflow_ids=[wfid_no_attrs])[0].attributes == {
        "merged": True
    }

    # Passing None clears the attributes
    CRAWLOS.update_workflow_attributes(wfid, None)
    assert CRAWLOS.list_workflows(workflow_ids=[wfid])[0].attributes is None


@pytest.mark.asyncio
async def test_update_workflow_attributes_async(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def noop_workflow() -> None:
        return None

    wfid = str(uuid.uuid4())
    with SetWorkflowAttributes({"customer": "acme"}):
        with SetWorkflowID(wfid):
            noop_workflow()

    await CRAWLOS.update_workflow_attributes_async(wfid, {"customer": "bigco"})
    await CRAWLOS.update_workflow_attributes_async(wfid, {"tier": 2}, merge=True)
    statuses = await CRAWLOS.list_workflows_async(workflow_ids=[wfid])
    assert statuses[0].attributes == {"customer": "bigco", "tier": 2}


def test_update_workflow_attributes_validation(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def noop_workflow() -> None:
        return None

    wfid = str(uuid.uuid4())
    with SetWorkflowID(wfid):
        noop_workflow()

    with pytest.raises(Exception, match="must be a dict"):
        CRAWLOS.update_workflow_attributes(wfid, ["not", "a", "dict"])  # type: ignore[arg-type]
    with pytest.raises(Exception, match="must be JSON-serializable"):
        CRAWLOS.update_workflow_attributes(wfid, {"obj": object()})
    with pytest.raises(CRAWLOSException, match="Cannot merge None"):
        CRAWLOS.update_workflow_attributes(wfid, None, merge=True)
    with pytest.raises(ValueError, match="requires merge=True"):
        crawlos._sys_db.update_workflow_attributes(wfid, {}, remove=["a"])


def test_update_workflow_attributes_of_missing_workflow(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    missing = str(uuid.uuid4())
    with pytest.raises(CRAWLOSNonExistentWorkflowError, match=missing):
        CRAWLOS.update_workflow_attributes(missing, {"a": 1})
    with pytest.raises(CRAWLOSNonExistentWorkflowError, match=missing):
        CRAWLOS.update_workflow_attributes(missing, {"a": 1}, merge=True)
    with pytest.raises(CRAWLOSNonExistentWorkflowError, match=missing):
        client.update_workflow_attributes(missing, None)
    assert CRAWLOS.list_workflows(workflow_ids=[missing]) == []


@pytest.mark.asyncio
async def test_update_workflow_attributes_async_of_missing_workflow(
    crawlos: CRAWLOS, client: CRAWLOSClient
) -> None:
    missing = str(uuid.uuid4())
    with pytest.raises(CRAWLOSNonExistentWorkflowError, match=missing):
        await CRAWLOS.update_workflow_attributes_async(missing, None)
    with pytest.raises(CRAWLOSNonExistentWorkflowError, match=missing):
        await client.update_workflow_attributes_async(missing, {"a": 1}, merge=True)


def test_update_workflow_attributes_merge_many_keys(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def noop_workflow() -> None:
        return None

    with SetWorkflowAttributes({"k0": "old", "keep": True}):
        handle = CRAWLOS.start_workflow(noop_workflow)
    handle.get_result()

    # Enough keys to span several SQLite json_set chunks
    many = {f"k{i}": i for i in range(300)}
    CRAWLOS.update_workflow_attributes(handle.workflow_id, many, merge=True)
    assert handle.get_status().attributes == {**many, "keep": True}


def test_update_workflow_attributes_merge_concurrently(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def noop_workflow() -> None:
        return None

    handle = CRAWLOS.start_workflow(noop_workflow)
    handle.get_result()

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(
            pool.map(
                lambda i: crawlos._sys_db.update_workflow_attributes(
                    handle.workflow_id, {str(i): i, "last": i}, merge=True
                ),
                range(8),
            )
        )

    attributes = handle.get_status().attributes
    assert attributes is not None
    assert attributes.pop("last") in range(8)
    assert attributes == {str(i): i for i in range(8)}


def test_update_workflow_attributes_after_rewind(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def noop_workflow() -> None:
        return None

    with SetWorkflowAttributes({"source": "original"}):
        handle = CRAWLOS.start_workflow(noop_workflow)
    handle.get_result()

    for attempt in range(1, 3):
        CRAWLOS.rewind_workflow(handle.workflow_id).get_result()
        CRAWLOS.update_workflow_attributes(
            handle.workflow_id, {f"rewind_{attempt}": True}, merge=True
        )

    assert handle.get_status().attributes == {
        "source": "original",
        "rewind_1": True,
        "rewind_2": True,
    }


def update_attributes(
    crawlos: CRAWLOS,
    workflow_ids: list[str],
    set_attributes: dict[str, Any],
    remove_keys: list[str],
) -> None:
    crawlos._sys_db.update_workflow_attributes(
        workflow_ids, set_attributes, merge=True, remove=remove_keys
    )


def test_attribute_update_sets_and_removes_keys(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def noop_workflow() -> None:
        return None

    with SetWorkflowAttributes(
        {"customer": "acme", "stale": 1, "nested": {"old": 1}, "crawlos.reserved": "kept"}
    ):
        first = CRAWLOS.start_workflow(noop_workflow)
    with SetWorkflowAttributes({"stale": 2, "region": "eu"}):
        second = CRAWLOS.start_workflow(noop_workflow)
    untouched = CRAWLOS.start_workflow(noop_workflow)
    for handle in (first, second, untouched):
        handle.get_result()

    # A duplicate ID counts once, and removing a key a workflow lacks is no error.
    update_attributes(
        crawlos,
        [first.workflow_id, second.workflow_id, first.workflow_id],
        {"nested": {"new": 2}, "nullable": None},
        ["stale", "absent"],
    )
    assert first.get_status().attributes == {
        "customer": "acme",
        "nested": {"new": 2},
        "nullable": None,
        "crawlos.reserved": "kept",
    }
    assert second.get_status().attributes == {
        "region": "eu",
        "nested": {"new": 2},
        "nullable": None,
    }
    assert untouched.get_status().attributes is None

    update_attributes(crawlos, [second.workflow_id], {}, ["region", "nested", "nullable"])
    assert second.get_status().attributes == {}


def test_attribute_update_refuses_missing_workflows(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def noop_workflow() -> None:
        return None

    with SetWorkflowAttributes({"customer": "acme"}):
        handle = CRAWLOS.start_workflow(noop_workflow)
    handle.get_result()

    # An ID may hold the separator the message joins IDs with.
    missing = [f"missing, {uuid.uuid4()}", str(uuid.uuid4())]
    with pytest.raises(CRAWLOSNonExistentWorkflowsError) as raised:
        update_attributes(
            crawlos,
            [missing[0], handle.workflow_id, missing[1], missing[0]],
            {"tier": 1},
            ["customer"],
        )
    assert raised.value.missing_workflow_ids == missing
    assert pickle.loads(pickle.dumps(raised.value)).missing_workflow_ids == missing
    assert handle.get_status().attributes == {"customer": "acme"}


def test_attribute_update_refuses_setting_and_removing_a_key(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def noop_workflow() -> None:
        return None

    with SetWorkflowAttributes({"customer": "acme"}):
        handle = CRAWLOS.start_workflow(noop_workflow)
    handle.get_result()

    with pytest.raises(ValueError, match="customer"):
        update_attributes(
            crawlos, [handle.workflow_id], {"customer": "bigco", "tier": 1}, ["customer"]
        )
    assert handle.get_status().attributes == {"customer": "acme"}


@pytest.mark.parametrize(
    "key",
    ['a"b', "é", "a\\b", "", "a.b", "a[0]", "$", "a'b", "日本", "😀", "a\nb", "crawlos.x"],
)
def test_attribute_update_any_key(crawlos: CRAWLOS, key: str) -> None:
    @CRAWLOS.workflow()
    def noop_workflow() -> None:
        return None

    with SetWorkflowAttributes({"keep": True}):
        handle = CRAWLOS.start_workflow(noop_workflow)
    handle.get_result()

    def update(set_attributes: dict[str, Any], remove_keys: list[str]) -> Any:
        update_attributes(crawlos, [handle.workflow_id], set_attributes, remove_keys)
        return handle.get_status().attributes

    assert update({key: 1}, []) == {"keep": True, key: 1}
    assert update({key: 2}, []) == {"keep": True, key: 2}
    assert update({"other": 3}, ["absent"]) == {"keep": True, key: 2, "other": 3}
    assert update({}, [key]) == {"keep": True, "other": 3}


def test_attribute_update_preserves_values(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def noop_workflow() -> None:
        return None

    values = {
        "null": None,
        "true": True,
        "false": False,
        "integer": 2**70 + 1,
        "float": 0.1 + 0.2,
        "whole float": 1.0,
        "text": 'it\'s "quoted" \\ é\n',
        "json text": '{"a": 1}',
        "list": [1, "two", None, True, {"a": 0.1 + 0.2}],
        "object": {"a": {"b": None}, 'c"d': [False]},
        "empty list": [],
        "empty object": {},
    }
    with SetWorkflowAttributes(values):
        kept = CRAWLOS.start_workflow(noop_workflow)
    written = CRAWLOS.start_workflow(noop_workflow)
    kept.get_result()
    written.get_result()

    update_attributes(crawlos, [kept.workflow_id], {"new": 1}, ["absent"])
    update_attributes(crawlos, [written.workflow_id], values, [])

    # repr tells True from 1 and 1 from 1.0, which compare equal.
    def typed(attributes: Any) -> dict[str, str]:
        return {key: repr(value) for key, value in attributes.items()}

    assert typed(written.get_status().attributes) == typed(values)
    assert typed(kept.get_status().attributes) == typed({**values, "new": 1})


def store_attributes(crawlos: CRAWLOS, workflow_id: str, stored: Optional[str]) -> None:
    """Store attributes the API would refuse or write differently."""
    column_type = "TEXT" if using_sqlite() else "JSONB"
    table = crawlos._sys_db.tables.workflow_status
    value = sa.text(f"CAST(:stored AS {column_type})").bindparams(stored=stored)
    with crawlos._sys_db.engine.begin() as c:
        c.execute(
            sa.update(table)
            .where(table.c.workflow_uuid == workflow_id)
            .values(attributes=value)
        )


@pytest.mark.parametrize("stored", [None, "null", "[1, 2]", '"text"', "3", "true"])
def test_attribute_update_of_non_object_attributes(
    crawlos: CRAWLOS, stored: Optional[str]
) -> None:
    @CRAWLOS.workflow()
    def noop_workflow() -> None:
        return None

    handle = CRAWLOS.start_workflow(noop_workflow)
    handle.get_result()

    store_attributes(crawlos, handle.workflow_id, stored)
    update_attributes(crawlos, [handle.workflow_id], {"a": 1}, ["b"])
    assert handle.get_status().attributes == {"a": 1}

    store_attributes(crawlos, handle.workflow_id, stored)
    update_attributes(crawlos, [handle.workflow_id], {}, ["b"])
    assert handle.get_status().attributes == {}


@pytest.mark.parametrize(
    "stored",
    [
        '{"\\u00e9": 1, "a\\/b": 2, "keep": 3}',
        '{ "é" : 1 , "a/b" : 2 , "keep" : 3 }\n',
    ],
)
def test_attribute_update_of_stored_json_text(crawlos: CRAWLOS, stored: str) -> None:
    """Another writer may escape and space the stored JSON differently."""
    if not using_sqlite():
        pytest.skip("Postgres stores JSONB, not text")

    @CRAWLOS.workflow()
    def noop_workflow() -> None:
        return None

    handle = CRAWLOS.start_workflow(noop_workflow)
    handle.get_result()
    store_attributes(crawlos, handle.workflow_id, stored)

    update_attributes(crawlos, [handle.workflow_id], {"é": "new"}, ["a/b"])
    status = CRAWLOS.list_workflows(workflow_ids=[handle.workflow_id])[0]
    assert status.attributes == {"é": "new", "keep": 3}


def test_attribute_update_keeps_a_lone_surrogate(crawlos: CRAWLOS) -> None:
    if not using_sqlite():
        pytest.skip("JSONB can't store a lone surrogate")

    @CRAWLOS.workflow()
    def noop_workflow() -> None:
        return None

    with SetWorkflowAttributes({"text": "\ud800"}):
        handle = CRAWLOS.start_workflow(noop_workflow)
    handle.get_result()

    update_attributes(crawlos, [handle.workflow_id], {"new": 1}, [])
    assert handle.get_status().attributes == {"text": "\ud800", "new": 1}


def test_attribute_update_list_filter(crawlos: CRAWLOS, skip_with_sqlite: None) -> None:
    @CRAWLOS.workflow()
    def noop_workflow() -> None:
        return None

    with SetWorkflowAttributes({"stale": True}):
        handles = [CRAWLOS.start_workflow(noop_workflow) for _ in range(3)]
    for handle in handles:
        handle.get_result()
    ids = [handle.workflow_id for handle in handles]

    def matched_ids(attributes: dict[str, Any]) -> set[str]:
        return {s.workflow_id for s in CRAWLOS.list_workflows(attributes=attributes)}

    update_attributes(crawlos, ids[:2], {"ticket": "INC-412", "note": None}, ["stale"])
    assert matched_ids({"ticket": "INC-412"}) == set(ids[:2])
    assert matched_ids({"note": None}) == set(ids[:2])
    assert matched_ids({"stale": True}) == {ids[2]}


def test_attribute_update_concurrently(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def noop_workflow() -> None:
        return None

    with SetWorkflowAttributes({f"old{i}": i for i in range(8)}):
        handles = [CRAWLOS.start_workflow(noop_workflow) for _ in range(2)]
    for handle in handles:
        handle.get_result()
    ids = [handle.workflow_id for handle in handles]

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(
            pool.map(
                lambda i: update_attributes(crawlos, ids, {f"new{i}": i}, [f"old{i}"]),
                range(8),
            )
        )

    for handle in handles:
        assert handle.get_status().attributes == {f"new{i}": i for i in range(8)}


def test_update_workflow_attributes_in_workflow(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    def updating_workflow() -> None:
        assert CRAWLOS.workflow_id is not None
        CRAWLOS.update_workflow_attributes(CRAWLOS.workflow_id, {"phase": "running"})
        CRAWLOS.update_workflow_attributes(CRAWLOS.workflow_id, {"progress": 50}, merge=True)

    wfid = str(uuid.uuid4())
    with SetWorkflowAttributes({"phase": "start"}):
        with SetWorkflowID(wfid):
            updating_workflow()

    assert CRAWLOS.list_workflows(workflow_ids=[wfid])[0].attributes == {
        "phase": "running",
        "progress": 50,
    }

    # Each update is recorded as a step so it runs exactly once on recovery
    steps = CRAWLOS.list_workflow_steps(wfid)
    assert [s["function_name"] for s in steps] == [
        "CRAWLOS.updateWorkflowAttributes",
        "CRAWLOS.updateWorkflowAttributes",
    ]


@pytest.mark.asyncio
async def test_update_workflow_attributes_async_in_workflow(crawlos: CRAWLOS) -> None:
    @CRAWLOS.workflow()
    async def target_workflow(x: int) -> int:
        return x

    target_id = str(uuid.uuid4())
    with SetWorkflowAttributes({"phase": "start"}):
        with SetWorkflowID(target_id):
            target_handle = await CRAWLOS.start_workflow_async(target_workflow, 5)
    assert (await target_handle.get_result()) == 5

    @CRAWLOS.step()
    async def marker_step(label: str) -> str:
        return label

    @CRAWLOS.workflow()
    async def management_workflow() -> None:
        # Interleave the update with real steps to prove the step ID is reserved
        # in the correct sequence even though the update runs in a worker thread.
        await marker_step("before")
        await CRAWLOS.update_workflow_attributes_async(target_id, {"phase": "managed"})
        await CRAWLOS.update_workflow_attributes_async(
            target_id, {"owner": "mgmt"}, merge=True
        )
        await marker_step("after")

    mgmt_wfid = str(uuid.uuid4())
    with SetWorkflowID(mgmt_wfid):
        handle = await CRAWLOS.start_workflow_async(management_workflow)
    await handle.get_result()

    # The update took effect on the target workflow
    statuses = await CRAWLOS.list_workflows_async(workflow_ids=[target_id])
    assert statuses[0].attributes == {"phase": "managed", "owner": "mgmt"}

    # Each update is checkpointed as its own step, correctly ordered between the
    # surrounding real steps (no function-ID collision or off-by-one).
    steps = await CRAWLOS.list_workflow_steps_async(mgmt_wfid)
    names = [s["function_name"] for s in steps]
    assert len(names) == 4
    assert "marker_step" in names[0]
    assert names[1] == "CRAWLOS.updateWorkflowAttributes"
    assert names[2] == "CRAWLOS.updateWorkflowAttributes"
    assert "marker_step" in names[3]

    # The sync method refuses to run inside an event loop, steering async callers
    # to the _async variant.
    with pytest.raises(RuntimeError, match="update_workflow_attributes_async"):
        CRAWLOS.update_workflow_attributes(target_id, {"phase": "nope"})


def test_update_workflow_attributes_client(client: CRAWLOSClient, crawlos: CRAWLOS) -> None:
    options: EnqueueOptions = {
        "queue_name": "unconsumed_queue",
        "workflow_name": "client_workflow",
        "attributes": {"source": "client"},
    }
    handle: WorkflowHandle[Any] = client.enqueue(options, 1)
    assert handle.get_status().attributes == {"source": "client"}

    client.update_workflow_attributes(handle.workflow_id, {"source": "updated"})
    assert handle.get_status().attributes == {"source": "updated"}

    client.update_workflow_attributes(handle.workflow_id, {"count": 1}, merge=True)
    assert handle.get_status().attributes == {"source": "updated", "count": 1}

    with pytest.raises(CRAWLOSException, match="Cannot merge None"):
        client.update_workflow_attributes(handle.workflow_id, None, merge=True)

    client.update_workflow_attributes(handle.workflow_id, None)
    assert handle.get_status().attributes is None


@pytest.mark.asyncio
async def test_update_workflow_attributes_client_async(
    client: CRAWLOSClient, crawlos: CRAWLOS
) -> None:
    options: EnqueueOptions = {
        "queue_name": "unconsumed_queue",
        "workflow_name": "client_workflow",
        "attributes": {"source": "client_async"},
    }
    handle: WorkflowHandle[Any] = client.enqueue(options, 1)
    await client.update_workflow_attributes_async(
        handle.workflow_id, {"source": "updated_async"}
    )
    await client.update_workflow_attributes_async(
        handle.workflow_id, {"count": 1}, merge=True
    )
    assert handle.get_status().attributes == {"source": "updated_async", "count": 1}


def test_attributes_debouncer(crawlos: CRAWLOS, skip_with_sharding: None) -> None:
    @CRAWLOS.workflow()
    def debounced_workflow(x: int) -> int:
        return x

    debouncer = Debouncer.create(debounced_workflow)
    with SetWorkflowAttributes({"source": "debouncer"}):
        handle = debouncer.debounce("key", 1.0, 5)
    assert handle.get_result() == 5
    assert handle.get_status().attributes == {"source": "debouncer"}
