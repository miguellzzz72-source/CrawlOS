import pytest
from sqlalchemy.exc import IntegrityError

from crawlos import CRAWLOS, CRAWLOSConfig


def test_workflow_export(crawlos: CRAWLOS, config: CRAWLOSConfig) -> None:

    key = "key"
    value = "value"

    @CRAWLOS.step()
    def step() -> None:
        return

    @CRAWLOS.workflow()
    def child_workflow() -> None:
        return grandchild_workflow()

    @CRAWLOS.workflow()
    def grandchild_workflow() -> None:
        return

    @CRAWLOS.workflow()
    def workflow() -> str:
        child_workflow()
        for _ in range(10):
            step()
        CRAWLOS.set_event(key, value)
        CRAWLOS.write_stream(key, value)
        assert CRAWLOS.workflow_id
        return CRAWLOS.workflow_id

    workflow_id = workflow()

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

    # The imported workflow can be forked
    forked_workflow = CRAWLOS.fork_workflow(workflow_id, len(imported_steps))
    assert forked_workflow.get_result() == forked_workflow.workflow_id
    assert CRAWLOS.get_event(forked_workflow.workflow_id, key) == value

    CRAWLOS.destroy(destroy_registry=True)
