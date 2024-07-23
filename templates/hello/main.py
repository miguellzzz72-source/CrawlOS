from crawlos import CRAWLOS, WorkflowContext

crawlos = CRAWLOS()


@crawlos.workflow()
def example_workflow(ctx: WorkflowContext, var: str) -> str:
    return var


if __name__ == "__main__":
    assert example_workflow(crawlos.wf_ctx(), "mike") == "mike"
