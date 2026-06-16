import pytest
from sqlalchemy.exc import IntegrityError

from crawlos import CRAWLOS, CRAWLOSConfig, SetWorkflowAttributes


def test_workflow_export(crawlos: CRAWLOS, config: CRAWLOSConfig) -> None:

    key = "key"
    value = "value"
    attributes = {"customer": "acme", "region": "us-east-1"}

    @CRAWLOS.step()
    def step() -> None:
        return

    @CRAWLOS.workflow()
    def child_workflow() -> str:
        wfid = CRAWLOS.workflow_id
        assert wfid is not None
        grandchild_workflow()
        return wfid

    @CRAWLOS.workflow()
    def grandchild_workflow() -> str:
        wfid = CRAWLOS.workflow_id
        assert wfid is not None
        return wfid

    @CRAWLOS.workflow()
    def workflow() -> tuple[str, str]:
        assert CRAWLOS.workflow_id
        child_id = child_workflow()
        for _ in range(10):
            step()
        CRAWLOS.set_event(key, value)
        CRAWLOS.write_stream(key, value)
        return CRAWLOS.workflow_id, child_id

    with SetWorkflowAttributes(attributes):
        workflow_id, child_id = workflow()
    # Child workflow ID follows pattern: parent_id-function_id
    grandchild_id = f"{child_id}-1"

    # Capture the original status so we can confirm a faithful round-trip of
    # every persisted status field (not just the input/output/steps).
    original_status = CRAWLOS.get_workflow_status(workflow_id)
    assert original_status is not None
    assert original_status.attributes == attributes
    assert original_status.completed_at is not None

    exported_workflow = crawlos._sys_db.export_workflow(workflow_id, export_children=True)
    original_steps = CRAWLOS.list_workflow_steps(workflow_id)
    # Importing the workflow into an existing database fails with a
    # primary key conflict
    with pytest.raises(IntegrityError):
        crawlos._sys_db.import_workflow(exported_workflow)

    # Reset the system database
    CRAWLOS.destroy()
    crawlos = CRAWLOS(config=config)
    CRAWLOS.reset_system_database()
    CRAWLOS.launch()

    # Importing the workflow succeeds
    crawlos._sys_db.import_workflow(exported_workflow)

    # All workflow information is present
    assert CRAWLOS.get_event(workflow_id, key) == value
    read_values = []
    for v in CRAWLOS.read_stream(workflow_id, key):
        read_values.append(v)
    assert read_values == [value]
    imported_steps = CRAWLOS.list_workflow_steps(workflow_id)
    assert len(imported_steps) == len(original_steps)
    for imported_step, original_step in zip(imported_steps, original_steps):
        assert imported_step == original_step

    # The child workflows are also copied over
    assert len(CRAWLOS.list_workflows()) == 3

    # Verify parent relationships are preserved after import
    imported_parent_status = CRAWLOS.get_workflow_status(workflow_id)
    assert imported_parent_status is not None
    assert imported_parent_status.parent_workflow_id is None

    # Every persisted status field round-trips faithfully through export/import.
    assert imported_parent_status.attributes == attributes
    assert imported_parent_status.completed_at == original_status.completed_at
    assert imported_parent_status.status == original_status.status
    assert imported_parent_status.created_at == original_status.created_at
    assert imported_parent_status.updated_at == original_status.updated_at
    assert imported_parent_status.was_forked_from == original_status.was_forked_from

    imported_child_status = CRAWLOS.get_workflow_status(child_id)
    assert imported_child_status is not None
    assert imported_child_status.parent_workflow_id == workflow_id

    imported_grandchild_status = CRAWLOS.get_workflow_status(grandchild_id)
    assert imported_grandchild_status is not None
    assert imported_grandchild_status.parent_workflow_id == child_id

    # The imported workflow can be forked
    forked_workflow = CRAWLOS.fork_workflow(workflow_id, len(imported_steps))
    assert forked_workflow.get_result()[0] == forked_workflow.workflow_id
    assert CRAWLOS.get_event(forked_workflow.workflow_id, key) == value

    CRAWLOS.destroy(destroy_registry=True)
