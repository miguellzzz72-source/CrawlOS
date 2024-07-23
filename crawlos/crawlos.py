import logging
import os
from typing import Optional

from .crawlos_config import ConfigFile, load_config
from .system_database import SystemDatabase

crawlos_logger = logging.getLogger("crawlos")


class CRAWLOS:
    def __init__(self, config: Optional[ConfigFile] = None) -> None:
        if config is None:
            config = load_config()

        # Configure the CRAWLOS logger. Log to the console by default.
        if not crawlos_logger.handlers:
            crawlos_logger.propagate = False
            log_level = config.get("telemetry", {}).get("logs", {}).get("logLevel")  # type: ignore
            if log_level is not None:
                crawlos_logger.setLevel(log_level)
            console_handler = logging.StreamHandler()
            console_formatter = logging.Formatter(
                "%(asctime)s [%(levelname)8s] (%(name)s:%(filename)s:%(lineno)s) %(message)s",
                datefmt="%H:%M:%S",
            )
            console_handler.setFormatter(console_formatter)
            crawlos_logger.addHandler(console_handler)

        crawlos_logger.info("Initializing CRAWLOS!")
        self.config = config
        self.system_database = SystemDatabase(config)

    def example(self) -> str:
        return self.config["database"]["username"]

    def migrate(self) -> None:
        crawlos_logger.info("Migrating system database!")
        migration_dir = os.path.join(
            os.path.dirname(os.path.realpath(__file__)), "migrations"
        )
        self.system_database.migrate(migration_dir=migration_dir)
