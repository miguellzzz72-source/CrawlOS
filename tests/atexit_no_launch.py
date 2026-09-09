from crawlos import CRAWLOS
from crawlos._crawlos_config import CRAWLOSConfig


@CRAWLOS.workflow()
def my_function(foo: str) -> str:
    return foo


def default_config() -> CRAWLOSConfig:
    return {
        "name": "forgot-launch",
        "system_database_url": f"postgresql://postgres:doesntmatter@localhost:5432/notneeded",
    }


CRAWLOS(config=default_config())
