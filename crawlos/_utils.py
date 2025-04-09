import os

INTERNAL_QUEUE_NAME = "_crawlos_internal_queue"


class GlobalParams:
    app_version: str = os.environ.get("CRAWLOS__APPVERSION", "")
    executor_id: str = os.environ.get("CRAWLOS__VMID", "local")
