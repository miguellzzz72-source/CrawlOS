from crawlos import CRAWLOS, WorkflowContext
from crawlos.transaction import TransactionContext

crawlos = CRAWLOS()


@crawlos.workflow()
def example_workflow(ctx: WorkflowContext, var: str) -> str:
    return example_transaction(ctx.txn_ctx(), var)


@crawlos.transaction()
def example_transaction(ctx: TransactionContext, var: str) -> str:
    return var


if __name__ == "__main__":
    assert example_workflow(crawlos.wf_ctx(), "mike") == "mike"
