import logging
import os
from logging.handlers import RotatingFileHandler
from pathlib import Path


LOG_DIR = Path(os.getenv("BOT_LOG_DIR", "logs"))
LOG_FILE = LOG_DIR / os.getenv("BOT_LOG_FILE", "bot.log")


class SafeRotatingFileHandler(RotatingFileHandler):
    def emit(self, record: logging.LogRecord) -> None:
        try:
            super().emit(record)
        except OSError:
            self.handleError(record)

    def handleError(self, record: logging.LogRecord) -> None:
        # Disk-full logging errors must not interrupt the trading loop.
        return


def setup_logging(level: str | None = None) -> None:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    logging.raiseExceptions = False
    log_level = getattr(logging, (level or os.getenv("LOG_LEVEL", "INFO")).upper(), logging.INFO)
    root = logging.getLogger()
    if getattr(root, "_cryptobot_logging_ready", False):
        root.setLevel(log_level)
        return

    formatter = logging.Formatter(
        "%(asctime)s %(levelname)s [%(name)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    file_handler = SafeRotatingFileHandler(
        LOG_FILE,
        maxBytes=int(os.getenv("BOT_LOG_MAX_BYTES", "1048576")),
        backupCount=int(os.getenv("BOT_LOG_BACKUPS", "2")),
        encoding="utf-8",
    )
    file_handler.setFormatter(formatter)

    root.handlers.clear()
    root.addHandler(file_handler)
    root.setLevel(log_level)
    root._cryptobot_logging_ready = True


def get_logger(name: str) -> logging.Logger:
    setup_logging()
    return logging.getLogger(name)


def log_print(logger: logging.Logger, *args, sep: str = " ", end: str = "\n", file=None, flush: bool = False) -> None:
    message = sep.join(str(arg) for arg in args)
    if end and end != "\n":
        message += end
    try:
        logger.info(message)
    except OSError:
        pass
