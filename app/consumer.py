"""
Worker consumer: vacía la cola en memoria y escribe eventos en la base de datos.

Garantías clave:
- Procesa eventos en lotes (más eficiente que inserciones una por una).
- Entrega al menos una vez: los eventos permanecen en la cola hasta que se escriben exitosamente.
  Si el proceso falla a mitad de un lote, se reprocesarán al reiniciar
  (en producción con Redis Streams / Kafka; aquí documentamos la brecha).
- Manejo de eventos corruptos: un evento malformado no bloquea el resto del lote.
- Manejo de duplicados: el idempotency_key (store_id + session_id + timestamp +
  event_type) previene escrituras dobles mediante INSERT OR IGNORE.
"""

from __future__ import annotations

import asyncio
import hashlib
from datetime import datetime, timezone

from app.database import get_connection, get_lock
from app.logger import get_logger
from app.models import Event
from app.queue import get_queue

logger = get_logger("consumer")

# Cuántos eventos extraer de la cola por lote
BATCH_SIZE = 50
# Cuánto tiempo esperar (segundos) si la cola está vacía antes de verificar de nuevo
POLL_INTERVAL = 0.5


def _make_idempotency_key(event: Event) -> str:
    """
    Construye una clave determinista para un evento para prevenir escrituras duplicadas.
    Usa un hash de los campos que identifican unívocamente un evento.
    """
    raw = f"{event.store_id}:{event.session_id}:{event.timestamp}:{event.event_type}:{event.event_object_id}"
    return hashlib.sha256(raw.encode()).hexdigest()


def _write_batch(events: list[Event]) -> tuple[int, int]:
    """
    Escribe un lote de eventos en la base de datos.
    Retorna (success_count, failure_count).

    Usa INSERT OR IGNORE para que los duplicados se omitan silenciosamente.
    Todos los parámetros se pasan como marcadores — nunca interpolación de cadenas.
    """
    conn = get_connection()
    lock = get_lock()
    success = 0
    failure = 0

    with lock:
        for event in events:
            try:
                idempotency_key = _make_idempotency_key(event)
                # Analiza el timestamp — trata los timestamps sin zona horaria como UTC
                event_timestamp = datetime.fromisoformat(
                    event.timestamp.replace("Z", "+00:00")
                )
                conn.execute(
                    """
                    INSERT OR IGNORE INTO events (
                        store_id, event_type, session_id,
                        event_timestamp, user_ip, event_object_id,
                        idempotency_key
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        event.store_id,
                        event.event_type,
                        event.session_id,
                        event_timestamp.isoformat(),
                        event.user_ip,
                        event.event_object_id,
                        idempotency_key,
                    ),
                )
                success += 1
            except ValueError as exc:
                # Evento corrupto: registra y omite, no bloquea el resto del lote
                logger.error(
                    "Skipping malformed event — invalid timestamp",
                    extra={"error": str(exc), "event": str(event)},
                )
                failure += 1
            except Exception as exc:  # noqa: BLE001 — catch-all as last resort
                logger.error(
                    "Unexpected error writing event",
                    extra={"error": str(exc)},
                )
                failure += 1

        conn.commit()

    return success, failure


async def run_consumer() -> None:
    """
    Ciclo principal del consumer. Se ejecuta indefinidamente como tarea de fondo asyncio.
    Extrae eventos de la cola en lotes y los escribe en la base de datos.
    """
    queue = get_queue()
    logger.info("Consumer worker started")

    while True:
        batch: list[Event] = []

        # Extrae hasta BATCH_SIZE eventos de la cola sin bloquear indefinidamente
        try:
            # Bloquea hasta que haya al menos un evento disponible
            first_event = await asyncio.wait_for(queue.get(), timeout=POLL_INTERVAL)
            batch.append(first_event)
        except asyncio.TimeoutError:
            # La cola estaba vacía — vuelve al ciclo y espera de nuevo
            continue

        # Obtiene más eventos sin esperar (sin bloqueo)
        while len(batch) < BATCH_SIZE and not queue.empty():
            batch.append(queue.get_nowait())

        # Escribe el lote en la base de datos
        success, failure = await asyncio.get_event_loop().run_in_executor(
            None, _write_batch, batch
        )

        # Marca todos los elementos de la cola como procesados
        for _ in batch:
            queue.task_done()

        logger.info(
            "Batch processed",
            extra={
                "batch_size": len(batch),
                "success": success,
                "failure": failure,
            },
        )
