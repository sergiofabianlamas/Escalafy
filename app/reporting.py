"""
API de reportes: endpoints de solo lectura para dueños de tiendas.

Estrategia de rendimiento:
    Con 2M eventos/día, consultar eventos crudos en cada solicitud sería muy lento.
    Usamos dos capas de optimización:

    1. Tabla daily_aggregates (pre-agregada por el consumer):
       Almacena conteos del embudo por (store_id, fecha) para que el endpoint de reportes
       lea ~30 filas en lugar de millones de eventos crudos.

    2. Claves foráneas indexadas en events y session_user_links para que el
       endpoint de recorrido resuelva un checkout_id en milisegundos.

    En producción agregaríamos una caché Redis frente al endpoint de reportes
    (TTL ~5min) y vistas materializadas de PostgreSQL para los agregados.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta

from fastapi import APIRouter, HTTPException, Query

from app.database import get_connection
from app.logger import get_logger
from app.models import ConversionJourney, DailyReport, SessionSummary

logger = get_logger("reporting")

router = APIRouter()


def _date_range(from_date: date, to_date: date) -> list[str]:
    """Retorna una lista de cadenas de fechas ISO entre from_date y to_date inclusive."""
    days: list[str] = []
    current = from_date
    while current <= to_date:
        days.append(current.isoformat())
        current += timedelta(days=1)
    return days


@router.get("/stores/{store_id}/report")
def get_store_report(
    store_id: str,
    from_date: date = Query(..., alias="from"),
    to_date: date = Query(..., alias="to"),
) -> list[dict]:
    """
    Retorna métricas diarias del embudo para una tienda en un rango de fechas.

    Lee de daily_aggregates (pre-computado) — no de eventos crudos.
    Esto mantiene el tiempo de respuesta constante independientemente del volumen de eventos.
    """
    if to_date < from_date:
        raise HTTPException(status_code=400, detail="'to' must be >= 'from'")

    conn = get_connection()

    # Obtiene las filas pre-agregadas para el rango de fechas
    rows = conn.execute(
        """
        SELECT
            report_date,
            unique_users,
            sessions,
            page_views,
            add_to_carts,
            checkouts_started,
            checkouts_completed
        FROM daily_aggregates
        WHERE store_id = ?
          AND report_date BETWEEN ? AND ?
        ORDER BY report_date
        """,
        (store_id, from_date.isoformat(), to_date.isoformat()),
    ).fetchall()

    # Construye un índice para poder completar con ceros los días sin actividad
    rows_by_date = {row["report_date"]: row for row in rows}

    result: list[dict] = []
    for day in _date_range(from_date, to_date):
        if day in rows_by_date:
            row = rows_by_date[day]
            result.append(
                DailyReport(
                    date=day,
                    unique_users=row["unique_users"],
                    sessions=row["sessions"],
                    page_views=row["page_views"],
                    add_to_carts=row["add_to_carts"],
                    checkouts_started=row["checkouts_started"],
                    checkouts_completed=row["checkouts_completed"],
                ).__dict__
            )
        else:
            # El día existe en el rango pero no tuvo actividad
            result.append(
                DailyReport(
                    date=day,
                    unique_users=0,
                    sessions=0,
                    page_views=0,
                    add_to_carts=0,
                    checkouts_started=0,
                    checkouts_completed=0,
                ).__dict__
            )

    logger.info(
        "Report generated",
        extra={"store_id": store_id, "days": len(result)},
    )
    return result


@router.get("/conversions/{checkout_id}/journey")
def get_conversion_journey(checkout_id: str) -> dict:
    """
    Retorna el recorrido completo del cliente que llevó a un checkout determinado.

    Pasos:
    1. Encuentra la tienda y la fecha de conversión a partir del evento de checkout.
    2. Encuentra el user_id vinculado a la sesión que realizó el checkout.
    3. Encuentra todas las sesiones de ese usuario (antes de la conversión).
    4. Para cada sesión, retorna la lista ordenada de eventos.
    """
    conn = get_connection()

    # Paso 1: Encuentra el evento de checkout
    checkout_row = conn.execute(
        """
        SELECT store_id, session_id, event_timestamp
        FROM events
        WHERE event_object_id = ?
          AND event_type IN ('checkout_start', 'checkout_success')
        ORDER BY event_timestamp DESC
        LIMIT 1
        """,
        (checkout_id,),
    ).fetchone()

    if checkout_row is None:
        raise HTTPException(status_code=404, detail="Checkout not found")

    store_id: str = checkout_row["store_id"]
    checkout_session: str = checkout_row["session_id"]
    conversion_date: str = checkout_row["event_timestamp"]

    # Paso 2: Encuentra el user_id para esta sesión
    user_row = conn.execute(
        """
        SELECT user_id FROM session_user_links
        WHERE session_id = ? AND store_id = ?
        """,
        (checkout_session, store_id),
    ).fetchone()

    if user_row is None:
        raise HTTPException(
            status_code=404,
            detail="User identity not yet resolved — try again shortly",
        )

    user_id: int = user_row["user_id"]

    # Paso 3: Encuentra todas las sesiones de este usuario, ordenadas por primer evento
    session_rows = conn.execute(
        """
        SELECT DISTINCT sul.session_id,
               MIN(e.event_timestamp) AS first_seen,
               MAX(e.event_timestamp) AS last_seen
        FROM session_user_links sul
        JOIN events e ON e.session_id = sul.session_id
        WHERE sul.user_id = ?
          AND sul.store_id = ?
        GROUP BY sul.session_id
        ORDER BY first_seen
        """,
        (user_id, store_id),
    ).fetchall()

    # Paso 4: Para cada sesión, obtiene sus eventos en orden
    sessions: list[dict] = []
    for session_row in session_rows:
        sid: str = session_row["session_id"]
        event_rows = conn.execute(
            """
            SELECT event_type, event_object_id
            FROM events
            WHERE session_id = ?
            ORDER BY event_timestamp
            """,
            (sid,),
        ).fetchall()

        session_events = [
            {"type": row["event_type"], "object_id": row["event_object_id"]}
            for row in event_rows
        ]

        sessions.append(
            SessionSummary(
                session_id=sid,
                first_seen=session_row["first_seen"],
                last_seen=session_row["last_seen"],
                events=session_events,
            ).__dict__
        )

    journey = ConversionJourney(
        checkout_id=checkout_id,
        store_id=store_id,
        conversion_date=conversion_date,
        sessions=sessions,
    )

    logger.info(
        "Journey resolved",
        extra={
            "checkout_id": checkout_id,
            "sessions_count": len(sessions),
        },
    )
    return journey.__dict__
