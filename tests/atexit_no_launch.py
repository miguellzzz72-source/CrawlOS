from crawlos import CRAWLOS
from crawlos.crawlos_config import ConfigFile


@CRAWLOS.workflow()
def my_function(foo: str) -> str:
    return foo


def default_config() -> ConfigFile:
    return {
        "name": "forgot-launch",
        "language": "python",
        "database": {
            "hostname": "localhost",
            "port": 5432,
            "username": "postgres",
            "password": "doesntmatter",
            "app_db_name": "doesntmatter",
        },
        "runtimeConfig": {
            "start": ["doesntmatter"],
        },
        "telemetry": {},
        "env": {},
    }


CRAWLOS(config=default_config(), launch=False)
