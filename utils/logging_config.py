"""
Module for centralized logging configuration.
"""

import logging
import os
from sys import stdout
from discord_logging.handler import DiscordHandler


def build_logger():
    """create the logger instance"""
    # Define logger
    logger = logging.getLogger(os.getenv("LOG_LEVEL", "WARNING").upper())

    if not logger.handlers:
        logger.setLevel(logging.DEBUG)  # set logger level
        # In persist mode each iteration's child process gets RUN_ID (#213),
        # and every line says which run it belongs to, so Grafana can show
        # one run's log on its own, like a GitHub Actions run.
        run_tag = ""
        if os.getenv("RUN_ID"):
            run_tag = (
                f"[run={os.getenv('RUN_ID')} "
                f"ops={os.getenv('OPERATION', '') or '-'}] "
            )
        log_formatter = logging.Formatter(
            "%(name)-12s %(asctime)s %(levelname)-8s "
            + run_tag.replace("%", "%%")
            + "%(filename)s:%(funcName)s %(message)s"
        )

        # Console handler
        console_handler = logging.StreamHandler(stdout)  # set streamhandler to stdout
        console_handler.setFormatter(log_formatter)
        logger.addHandler(console_handler)

        # File handler. LOG_FILE="" turns it off: in persist mode the container
        # lives for weeks and Docker already keeps (and rotates) stdout (#214).
        log_file = os.getenv("LOG_FILE", "logging.log")
        if log_file:
            file_handler = logging.FileHandler(log_file)
            file_handler.setFormatter(log_formatter)
            logger.addHandler(file_handler)

        # Discord handler (optional)
        discord_webhook_url = os.getenv("DISCORD_WEBHOOK_URL", None)
        if discord_webhook_url:
            try:
                discord_formatter = logging.Formatter("%(message)s")
                discord_handler = DiscordHandler(
                    "Supermarket Scraping Bot",
                    discord_webhook_url,
                    avatar_url="https://cdn-icons-png.flaticon.com/512/3081/3081840.png",
                )
                discord_handler.setFormatter(discord_formatter)
                # Only log ERROR and CRITICAL messages to Discord to avoid spam.
                # Persist mode sets DISCORD_LOG_LEVEL=CRITICAL: there, failures
                # reach Discord once per state change instead (#212).
                discord_handler.setLevel(
                    os.getenv("DISCORD_LOG_LEVEL", "ERROR").strip().upper()
                )
                logger.addHandler(discord_handler)
                logger.info("Discord logging handler enabled")
            except Exception as e:
                logger.warning(f"Failed to initialize Discord handler: {e}")
    return logger


class Logger:
    """a static logger class to share will all components"""

    logger = build_logger()

    @classmethod
    def info(cls, msg, *args, **kwargs):
        """log info"""
        cls.logger.info(msg, *args, **kwargs)

    @classmethod
    def debug(cls, msg, *args, **kwargs):
        """log debug"""
        cls.logger.debug(msg, *args, **kwargs)

    @classmethod
    def error(cls, msg, *args, **kwargs):
        """log error"""
        cls.logger.error(msg, *args, **kwargs)

    @classmethod
    def warning(cls, msg, *args, **kwargs):
        """log warning"""
        cls.logger.warning(msg, *args, **kwargs)

    @classmethod
    def critical(cls, msg, *args, **kwargs):
        """log critical"""
        cls.logger.critical(msg, *args, **kwargs)
