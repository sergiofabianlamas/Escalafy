"""
Logger JSON estructurado.
Cada línea de log es un objeto JSON único con: timestamp, level, message, component.
Esto facilita el análisis y envío de logs a cualquier agregador (Datadog, CloudWatch, etc).
"""

from __future__ import annotations

import json
import logging
import sys
from datetime import datetime, timezone


class JsonFormatter(logging.Formatter):
    """Formatea registros de log como objetos JSON de una sola línea."""

    def __init__(self, component: str) -> None:
        super().__init__()
        self.component = component

    def format(self, record: logging.LogRecord) -> str:
        log_object: dict = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "message": record.getMessage(),
            "component": self.component,
        }
        # Incluye información de excepción si está presente
        if record.exc_info:
            log_object["exception"] = self.formatException(record.exc_info)
        return json.dumps(log_object)


def get_logger(component: str) -> logging.Logger:
    """
    Retorna un logger que emite JSON estructurado a stdout.

    Uso:
        logger = get_logger("api")
        logger.info("Server started", extra={"port": 8000})
    """
    logger = logging.getLogger(component)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JsonFormatter(component))
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        # Evita la propagación al logger raíz (evita líneas duplicadas)
        logger.propagate = False
    return logger
