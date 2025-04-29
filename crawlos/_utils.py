import importlib.metadata
import os

INTERNAL_QUEUE_NAME = "_crawlos_internal_queue"

request_id_header = "x-request-id"


class GlobalParams:
    app_version: str = os.environ.get("CRAWLOS__APPVERSION", "")
    executor_id: str = os.environ.get("CRAWLOS__VMID", "local")
    try:
        # Only works on Python >= 3.8
        crawlos_version = importlib.metadata.version("crawlos")
    except importlib.metadata.PackageNotFoundError:
        # If package is not installed or during development
        crawlos_version = "unknown"
