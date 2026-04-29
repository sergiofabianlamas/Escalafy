"""
Aplicación principal de FastAPI.

Responsabilidades:
- POST /events        — ingesta de un evento individual
- POST /events/batch  — ingesta de hasta 100 eventos
- GET  /health        — verificación de salud del servicio
- GET  /stores/{store_id}/report     — reporte diario del embudo
- GET  /conversions/{checkout_id}/journey — recorrido del cliente

Al inicio:
- Ejecuta las migraciones de BD
- Lanza los workers de fondo: consumer, identity y aggregation
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, field_validator

from app.aggregation import run_aggregation_worker
from app.consumer import run_consumer
from app.database import run_migrations
from app.identity import run_identity_worker
from app.logger import get_logger
from app.models import AcceptedResponse, ErrorDetail, HealthResponse
from app.queue import get_queue, queue_size
from app.reporting import router as reporting_router

logger = get_logger("api")

app = FastAPI(
    title="Escalafy Analytics Pipeline",
    description="Event ingestion and reporting API for e-commerce analytics.",
    version="1.0.0",
)

# Monta los endpoints de reportes
app.include_router(reporting_router)


# ---------------------------------------------------------------------------
# Modelos de entrada Pydantic para validación de solicitudes
# ---------------------------------------------------------------------------

VALID_EVENT_TYPES = {"page_view", "add_to_cart", "checkout_start", "checkout_success"}


class EventInput(BaseModel):
    """Entrada validada para un evento individual."""
    store_id: str
    event_type: str
    session_id: str
    timestamp: str
    user_ip: str
    event_object_id: str

    @field_validator("event_type")
    @classmethod
    def validate_event_type(cls, value: str) -> str:
        if value not in VALID_EVENT_TYPES:
            raise ValueError(
                f"event_type must be one of: {', '.join(sorted(VALID_EVENT_TYPES))}"
            )
        return value

    @field_validator("timestamp")
    @classmethod
    def validate_timestamp(cls, value: str) -> str:
        try:
            datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError("timestamp must be a valid ISO 8601 string") from exc
        return value

    @field_validator("store_id", "session_id", "user_ip", "event_object_id")
    @classmethod
    def validate_not_empty(cls, value: str) -> str:
        if not value or not value.strip():
            raise ValueError("Field must not be empty")
        return value


# ---------------------------------------------------------------------------
# Inicio / apagado
# ---------------------------------------------------------------------------

@app.on_event("startup")
async def startup() -> None:
    """Inicializa la base de datos y lanza los workers de fondo."""
    run_migrations()
    # Lanza todos los workers de fondo como tareas concurrentes de asyncio
    asyncio.create_task(run_consumer())
    asyncio.create_task(run_identity_worker())
    asyncio.create_task(run_aggregation_worker())
    logger.info("Application started — all workers running")


# ---------------------------------------------------------------------------
# Manejo de errores
# ---------------------------------------------------------------------------

@app.exception_handler(422)
async def validation_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    """Convierte errores de validación de Pydantic a nuestro formato de error estructurado."""
    return JSONResponse(
        status_code=400,
        content=ErrorDetail(
            error="Validation error",
            detail=str(exc),
        ).__dict__,
    )


# ---------------------------------------------------------------------------
# Endpoints de ingesta
# ---------------------------------------------------------------------------

@app.get("/health")
def health_check() -> dict:
    """Retorna el estado de salud del servicio."""
    response = HealthResponse(
        status="ok",
        timestamp=datetime.now(timezone.utc).isoformat(),
        queue_size=queue_size(),
    )
    return response.__dict__


@app.post("/events", status_code=202)
async def ingest_event(event: EventInput) -> dict:
    """
    Acepta un evento individual y lo encola para procesamiento asíncrono.
    Retorna 202 Accepted inmediatamente — nunca bloquea en el procesamiento.
    """
    from app.models import Event

    queue = get_queue()
    domain_event = Event(
        store_id=event.store_id,
        event_type=event.event_type,
        session_id=event.session_id,
        timestamp=event.timestamp,
        user_ip=event.user_ip,
        event_object_id=event.event_object_id,
    )

    try:
        queue.put_nowait(domain_event)
    except asyncio.QueueFull:
        logger.error("Queue full — dropping event", extra={"store_id": event.store_id})
        raise HTTPException(status_code=503, detail="Service temporarily overloaded")

    logger.info("Event queued", extra={"store_id": event.store_id, "event_type": event.event_type})
    return AcceptedResponse(accepted=1).__dict__


@app.post("/events/batch", status_code=202)
async def ingest_batch(events: list[EventInput]) -> dict:
    """
    Acepta un lote de hasta 100 eventos.
    Valida todos los eventos antes de encolar alguno — los lotes parciales son rechazados.
    Retorna 202 Accepted inmediatamente.
    """
    from app.models import Event

    if len(events) == 0:
        raise HTTPException(status_code=400, detail="Batch must contain at least 1 event")

    if len(events) > 100:
        raise HTTPException(status_code=400, detail="Batch must not exceed 100 events")

    queue = get_queue()
    queued = 0

    for event in events:
        domain_event = Event(
            store_id=event.store_id,
            event_type=event.event_type,
            session_id=event.session_id,
            timestamp=event.timestamp,
            user_ip=event.user_ip,
            event_object_id=event.event_object_id,
        )
        try:
            queue.put_nowait(domain_event)
            queued += 1
        except asyncio.QueueFull:
            logger.error("Queue full mid-batch", extra={"queued_so_far": queued})
            break

    logger.info("Batch queued", extra={"count": queued})
    return AcceptedResponse(accepted=queued).__dict__
