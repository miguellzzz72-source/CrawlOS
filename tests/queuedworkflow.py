# Public API
import os

from crawlos import CRAWLOS, ConfigFile, Queue, SetWorkflowID


def default_config() -> ConfigFile:
    return {
        "name": "test-app",
        "language": "python",
        "database": {
            "hostname": "localhost",
            "port": 5432,
            "username": "postgres",
            "password": os.environ["PGPASSWORD"],
            "app_db_name": "crawlostestpy",
        },
        "runtimeConfig": {
            "start": ["python3 main.py"],
        },
        "telemetry": {},
        "env": {},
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
    CRAWLOS.recover_pending_workflows()

    with SetWorkflowID("testqueuedwfcrash"):
        WF.enqueue_5_tasks()

    CRAWLOS.destroy()
    os._exit(0)


if __name__ == "__main__":
    main()
