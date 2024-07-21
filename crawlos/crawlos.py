import logging
from typing import Optional

from .crawlos_config import ConfigFile, load_config


class CRAWLOS:
    logger = logging.getLogger("crawlos")

    def __init__(self, config: Optional[ConfigFile] = None) -> None:
        self.logger.info("Initializing CRAWLOS!")
        if config is None:
            config = load_config()
        self.config = config

    def example(self) -> str:
        return self.config["database"]["username"]
