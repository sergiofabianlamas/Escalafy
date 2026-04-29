"""
Cola de eventos en memoria usando asyncio.Queue.

Por qué este enfoque para la prueba:
- Sin infraestructura a configurar — funciona sin instalaciones adicionales
- asyncio.Queue es thread-safe e integra naturalmente con FastAPI

Lo que usaríamos en producción:
- Redis Streams: ligero, persistente, soporta grupos de consumidores para
  workers paralelos. Excelente para hasta ~100k eventos/seg.
- Apache Kafka: para mayor throughput (millones de eventos/seg),
  retención prolongada y reproducción. Mejor opción para la trayectoria de crecimiento de Escalafy.

Compromiso explicado:
- asyncio.Queue vive en RAM → los eventos se pierden si el proceso falla.
- Redis Streams / Kafka persisten en disco → sobreviven a reinicios.
- Para esta prueba, documentamos la brecha y aceptamos el compromiso.
"""

from __future__ import annotations

import asyncio
from typing import Any

# La instancia global de la cola — compartida entre la API (productor) y
# el worker consumer (consumidor).
_queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=50_000)


def get_queue() -> asyncio.Queue[Any]:
    """Retorna la cola global de eventos."""
    return _queue


def queue_size() -> int:
    """Retorna el número actual de eventos esperando ser procesados."""
    return _queue.qsize()
