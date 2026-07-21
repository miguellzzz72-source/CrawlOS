# Public API
import os
import sys
from pathlib import Path

from crawlos import CRAWLOS, SetWorkflowID
from tests.conftest import default_config


@CRAWLOS.crawlos_class()
class WF:
    @staticmethod
    @CRAWLOS.workflow()
    def queued_task() -> int:
        CRAWLOS.sleep(0.1)
        return 1

    @staticmethod
    @CRAWLOS.workflow()
    def enqueue_5_tasks() -> int:
        for i in range(5):
            print(f"Iteration {i + 1}")
            wfh = CRAWLOS.start_workflow(WF.queued_task)
            wfh.get_result()
            CRAWLOS.sleep(0.9)

            if i == 3 and "DIE_ON_PURPOSE" in os.environ:
                print("CRASH")
                os._exit(1)
        return 5

    x = 5


def main() -> None:
    if len(sys.argv) < 2:
        print("Usage: queuedworkflow sqlite_path")
        os._exit(1)
    config = default_config(Path(sys.argv[1]))
    CRAWLOS(
        config={
            "name": "test-app",
            "system_database_url": config["system_database_url"],
            "application_database_url": config["application_database_url"],
        }
    )
    CRAWLOS.launch()
    CRAWLOS.register_queue("testq", concurrency=1, limiter={"limit": 1, "period": 1})
    CRAWLOS._recover_pending_workflows()

    with SetWorkflowID("testqueuedwfcrash"):
        WF.enqueue_5_tasks()

    CRAWLOS.destroy()
    os._exit(0)


if __name__ == "__main__":
    main()
