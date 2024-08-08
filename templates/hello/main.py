import sqlalchemy as sa
from fastapi import FastAPI

from crawlos import CRAWLOS

crawlos = CRAWLOS()
app = FastAPI()


@crawlos.workflow()
def example_workflow(var: str) -> str:
    CRAWLOS.logger.info("Running workflow!")
    return example_transaction(var)


@crawlos.transaction()
def example_transaction(var: str) -> str:
    rows = CRAWLOS.sql_session.execute(
        sa.text(
            "INSERT INTO crawlos_hello (name, greet_count) VALUES ('crawlos', 1) ON CONFLICT (name) DO UPDATE SET greet_count = crawlos_hello.greet_count + 1 RETURNING greet_count;"
        )
    ).all()
    return var + str(rows[0][0])


@app.get("/greeting/{name}")
def hello_crawlos(name: str) -> dict[str, str]:
    output = example_workflow(name)
    return {"name": output}
