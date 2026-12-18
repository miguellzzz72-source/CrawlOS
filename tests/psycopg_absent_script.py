"""Run workflows on SQLite with psycopg unimportable.

A user may exclude psycopg from their install, so importing crawlos must never need it. Run as
a subprocess by tests/test_postgres_driver.py::test_crawlos_runs_without_psycopg: the blocker has to
be installed before crawlos is imported.

Usage: python psycopg_absent_script.py <sqlite_path>
"""

import sys
from typing import Any, Optional, Sequence


class _BlockPsycopg:
    """Meta path finder that makes any psycopg import fail, as if it were not installed."""

    def find_spec(
        self, name: str, path: Optional[Sequence[str]] = None, target: Any = None
    ) -> None:
        if name.split(".")[0] in ("psycopg", "psycopg_binary"):
            raise ModuleNotFoundError(f"No module named {name!r}", name=name)
        return None


def main() -> None:
    sqlite_path = sys.argv[1]
    sys.meta_path.insert(0, _BlockPsycopg())

    # Imported here, not at module scope: the blocker must be in place first.
    import crawlos.cli.cli
    from crawlos import CRAWLOS, CRAWLOSClient, SQLAlchemyDatasource
    from crawlos._error import CRAWLOSInitializationError

    CRAWLOS(
        config={"name": "no-psycopg", "system_database_url": f"sqlite:///{sqlite_path}"}
    )

    @CRAWLOS.step()
    def a_step() -> str:
        return "stepped"

    @CRAWLOS.workflow()
    def a_workflow() -> str:
        return a_step()

    CRAWLOS.launch()
    assert a_workflow() == "stepped"
    CRAWLOS.destroy(destroy_registry=True)

    # A URL that needs psycopg says what to do about it.
    url = "postgresql://postgres:crawlos@localhost:1/none"
    for connect in (
        lambda: CRAWLOSClient(system_database_url=url, lazy=True),
        lambda: SQLAlchemyDatasource.create(url),
    ):
        try:
            connect()
        except CRAWLOSInitializationError as e:
            assert "crawlos[pg8000]" in str(e)
        else:
            raise AssertionError("Connected without psycopg")

    print("OK")


if __name__ == "__main__":
    main()
