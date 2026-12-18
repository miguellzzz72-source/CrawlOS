from crawlos import CRAWLOS


@CRAWLOS.workflow()
def duplicated_workflow_name(x: int) -> str:
    """Duplicates the registered name of a workflow in dupname_workflows_b.py"""
    return f"one:{x}"
