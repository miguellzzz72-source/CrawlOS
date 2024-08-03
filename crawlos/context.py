import os

from .logger import crawlos_logger


class CRAWLOSContext:
    def __init__(self) -> None:
        self.executor_id = os.environ.get("CRAWLOS__VMID", "local")
        self.app_version = os.environ.get("CRAWLOS__APPVERSION", "")
        self.app_id = os.environ.get("CRAWLOS__APPID", "")
        self.logger = crawlos_logger
