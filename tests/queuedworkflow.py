# Public API
import os
from urllib.parse import quote

from crawlos import CRAWLOS, CRAWLOSConfig, Queue, SetWorkflowID


def default_config() -> CRAWLOSConfig:
    return {
        "name": "test-app",
        "database_url": f"postgresql://postgres:{quote(os.environ.get('PGPASSWORD', 'crawlos'), safe='')}@localhost:5432/crawlostestpy",
    }


q = Queue("testq", concurrency=1, limiter={"limit": 1, "period": 1})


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
    CRAWLOS(config=default_config())
    CRAWLOS.launch()
    CRAWLOS._recover_pending_workflows()

    with SetWorkflowID("testqueuedwfcrash"):
        WF.enqueue_5_tasks()

    CRAWLOS.destroy()
    os._exit(0)


if __name__ == "__main__":
    main()
