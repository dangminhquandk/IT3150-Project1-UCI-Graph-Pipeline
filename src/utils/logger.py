"""Module cấu hình logging chuẩn hóa cho hệ thống phân tán."""

from __future__ import annotations

import logging
import sys


def get_logger(name: str = "GraphPipeline", level: str | None = "INFO") -> logging.Logger:
    """Khởi tạo hoặc lấy Logger với format chuẩn cho hệ thống phân tán.

    Định dạng bao gồm: Timestamp ISO8601, Logger Name, Log Level, Message.
    Đầu ra chuẩn là sys.stdout để tương thích với Docker & Spark driver logging.
    """
    logger = logging.getLogger(name)

    # Tránh gắn handler lặp lại nếu logger đã được khởi tạo
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        formatter = logging.Formatter(
            fmt="%(asctime)s [%(levelname)s] [%(name)s]: %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)

    if level:
        numeric_level = getattr(logging, level.upper(), logging.INFO)
        logger.setLevel(numeric_level)

    return logger
