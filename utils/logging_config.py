import logging
import os
import queue
import atexit
from logging.handlers import RotatingFileHandler
from logging.handlers import QueueHandler, QueueListener
from pathlib import Path


LOG_DIR = Path(os.getenv("BOT_LOG_DIR", "logs_paper_bot"))
LOG_FILE = LOG_DIR / os.getenv("BOT_LOG_FILE", "bot.log")
_listener: QueueListener | None = None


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
    global _listener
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

    log_queue: queue.SimpleQueue = queue.SimpleQueue()
    queue_handler = QueueHandler(log_queue)
    queue_handler.setLevel(log_level)
    _listener = QueueListener(log_queue, file_handler, respect_handler_level=True)
    _listener.start()
    atexit.register(_listener.stop)

    root.handlers.clear()
    root.addHandler(queue_handler)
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
