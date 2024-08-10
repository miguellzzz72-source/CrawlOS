import sqlalchemy as sa
from fastapi import FastAPI

from crawlos import CRAWLOS

app = FastAPI()
crawlos = CRAWLOS(app)


@app.get("/greeting/{name}")
@crawlos.workflow()
def example_workflow(name: str) -> dict[str, str]:
    CRAWLOS.logger.info("Running workflow!")
    output = example_transaction(name)
    return {"name": output}


@crawlos.transaction()
def example_transaction(name: str) -> str:
    rows = CRAWLOS.sql_session.execute(
        sa.text(
            "INSERT INTO crawlos_hello (name, greet_count) VALUES ('crawlos', 1) ON CONFLICT (name) DO UPDATE SET greet_count = crawlos_hello.greet_count + 1 RETURNING greet_count;"
        )
    ).all()
    return name + str(rows[0][0])
