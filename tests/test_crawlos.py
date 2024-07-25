import pytest

from crawlos.crawlos import CRAWLOS
from crawlos.workflows import WorkflowContext


def test_simple_workflow(crawlos: CRAWLOS) -> None:

    @crawlos.workflow()
    def test_workflow(ctx: WorkflowContext, var: str, var2: str) -> str:
        return var + var2

    assert test_workflow(crawlos.wf_ctx(), "bob", "bob") == "bobbob"


def test_exception_workflow(crawlos: CRAWLOS) -> None:

    @crawlos.workflow()
    def exception_workflow(ctx: WorkflowContext) -> None:
        raise Exception("test error")

    with pytest.raises(Exception) as exc_info:
        exception_workflow(crawlos.wf_ctx())

    assert "test error" in str(exc_info.value)
