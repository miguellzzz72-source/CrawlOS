import logging

from crawlos.crawlos_config import ConfigFile

crawlos_logger = logging.getLogger("crawlos")


def config_logger(config: ConfigFile) -> None:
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
