"""Structured-ish logging shared by every SkyFlow module."""

from __future__ import annotations

import logging
import os

_FORMAT = "%(asctime)s %(levelname)s %(name)s - %(message)s"


def get_logger(name: str) -> logging.Logger:
    if not logging.getLogger().handlers:
        logging.basicConfig(level=os.environ.get("SKYFLOW_LOG_LEVEL", "INFO"), format=_FORMAT)
        for noisy in ("great_expectations", "urllib3", "botocore"):
            logging.getLogger(noisy).setLevel(logging.WARNING)
    return logging.getLogger(name)
