from crawlos.crawlos import CRAWLOS
from crawlos.workflows import WorkflowContext


def test_crawlos(crawlos: CRAWLOS) -> None:

    @crawlos.workflow()
    def test_workflow(ctx: WorkflowContext, var: str, var2: str) -> str:
        return var

    assert test_workflow(crawlos.wf_ctx(), "bob", "bob") == "bob"
