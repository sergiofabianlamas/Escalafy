"""
Modelos de dominio para el pipeline de análisis de Escalafy.
Todas las entidades se representan como dataclasses — sin diccionarios crudos.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional


# ---------------------------------------------------------------------------
# Modelos de ingesta
# ---------------------------------------------------------------------------

@dataclass
class Event:
    """Un evento de análisis crudo recibido del snippet JS de una tienda."""
    store_id: str
    event_type: str
    session_id: str
    timestamp: str
    user_ip: str
    event_object_id: str


@dataclass
class EventBatch:
    """Un lote de hasta 100 eventos enviados juntos."""
    events: list[Event]


# ---------------------------------------------------------------------------
# Modelos de fila de base de datos
# ---------------------------------------------------------------------------

@dataclass
class StoredEvent:
    """Un evento tal como se almacena en la base de datos."""
    id: Optional[int]
    store_id: str
    event_type: str
    session_id: str
    event_timestamp: datetime
    user_ip: str
    event_object_id: str
    # Usado para idempotencia — previene el procesamiento duplicado
    idempotency_key: str


@dataclass
class UserProfile:
    """
    Una identidad de usuario resuelta.
    Construida por el worker de identidad a partir de señales de sesión anónimas.
    """
    id: Optional[int]
    store_id: str
    # IP canónica usada como señal de identidad principal
    primary_ip: str
    first_seen: datetime
    last_seen: datetime


@dataclass
class SessionUserLink:
    """Vincula un session_id a un user_id resuelto."""
    session_id: str
    user_id: int
    store_id: str


@dataclass
class DailyReport:
    """Una fila del reporte del embudo para un día individual."""
    date: str
    unique_users: int
    sessions: int
    page_views: int
    add_to_carts: int
    checkouts_started: int
    checkouts_completed: int


@dataclass
class SessionSummary:
    """Resumen de una sesión individual dentro de un recorrido de conversión."""
    session_id: str
    first_seen: str
    last_seen: str
    events: list[dict]


@dataclass
class ConversionJourney:
    """Recorrido completo del cliente para un checkout_id dado."""
    checkout_id: str
    store_id: str
    conversion_date: str
    sessions: list[SessionSummary]


# ---------------------------------------------------------------------------
# Modelos de respuesta de la API
# ---------------------------------------------------------------------------

@dataclass
class HealthResponse:
    """Respuesta para GET /health."""
    status: str
    timestamp: str
    queue_size: int


@dataclass
class AcceptedResponse:
    """Respuesta para solicitudes de ingesta aceptadas."""
    accepted: int
    message: str = "Events queued for processing"


@dataclass
class ErrorDetail:
    """Respuesta de error estructurada para 400 Bad Request."""
    error: str
    detail: str
    field: Optional[str] = None
