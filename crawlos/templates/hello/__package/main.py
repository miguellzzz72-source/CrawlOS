import sqlalchemy as sa
from fastapi import FastAPI
from sqlalchemy.dialects.postgresql import insert

from crawlos import CRAWLOS

from .schema import crawlos_hello

app = FastAPI()
CRAWLOS(app)


@app.get("/greeting/{name}")
@CRAWLOS.workflow()
def example_workflow(name: str) -> dict[str, str]:
    CRAWLOS.logger.info("Running workflow!")
    output = example_transaction(name)
    return {"name": output}


@CRAWLOS.transaction()
def example_transaction(name: str) -> str:
    query = (
        insert(crawlos_hello)
        .values(name="crawlos", greet_count=1)
        .on_conflict_do_update(
            index_elements=["name"], set_={"greet_count": crawlos_hello.c.greet_count + 1}
        )
        .returning(crawlos_hello.c.greet_count)
    )

    greet_count = CRAWLOS.sql_session.execute(query).scalar_one()
    CRAWLOS.logger.info(f"{name} greet_count: {greet_count}")
    return name + str(greet_count)
