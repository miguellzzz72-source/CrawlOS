import sqlalchemy as sa
from fastapi import FastAPI

from crawlos import CRAWLOS, WorkflowContext
from crawlos.transaction import TransactionContext

crawlos = CRAWLOS()

app = FastAPI()


@crawlos.workflow()
def example_workflow(ctx: WorkflowContext, var: str) -> str:
    return example_transaction(ctx.txn_ctx(), var)


@crawlos.transaction()
def example_transaction(ctx: TransactionContext, var: str) -> str:
    rows = ctx.session.execute(sa.text("SELECT 1")).fetchall()
    return var + str(rows[0][0])


@app.get("/greeting/{name}")
def hello_crawlos(name: str):
    output = example_workflow(crawlos.wf_ctx(), name)
    return {"name": output}
