import os

from crawlos import CRAWLOS, CRAWLOSConfig

config: CRAWLOSConfig = {
    "name": "crawlos-starter",
    "system_database_url": os.environ.get("CRAWLOS_SYSTEM_DATABASE_URL"),
}
CRAWLOS(config=config)


@CRAWLOS.step()
def step_one() -> None:
    print("Step one completed!")


@CRAWLOS.step()
def step_two() -> None:
    print("Step two completed!")


@CRAWLOS.workflow()
def crawlos_workflow() -> None:
    step_one()
    step_two()


if __name__ == "__main__":
    CRAWLOS.launch()
    crawlos_workflow()
