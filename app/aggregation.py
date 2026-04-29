"""
Worker de agregación: pre-computa métricas diarias del embudo en daily_aggregates.

¿Por qué pre-agregar?
    La API de reportes sirve a dueños de tiendas que consultan rangos de fechas.
    Con 2M eventos/día, una consulta COUNT sobre eventos crudos para un rango de 30 días
    escanearía 60M filas por solicitud — latencia inaceptable.

    Al materializar los conteos en daily_aggregates (una fila por tienda por día),
    el endpoint de reportes lee como máximo ~30 filas sin importar el volumen de eventos.

Este worker se ejecuta cada 60 segundos y actualiza los agregados de los últimos 2 días
(hoy + ayer) para capturar eventos que llegan tarde.
"""

from __future__ import annotations

import asyncio
from datetime import date, timedelta

from app.database import get_connection, get_lock
from app.logger import get_logger

logger = get_logger("aggregation")

AGGREGATION_INTERVAL = 60  # segundos


def _refresh_aggregates(target_date: date) -> None:
    """
    Recalcula daily_aggregates para una fecha específica en todas las tiendas.
    Usa INSERT OR REPLACE para que las re-ejecuciones sean siempre seguras.
    """
    conn = get_connection()
    lock = get_lock()
    date_str = target_date.isoformat()

    with lock:
        conn.execute(
            """
            INSERT OR REPLACE INTO daily_aggregates (
                store_id,
                report_date,
                unique_users,
                sessions,
                page_views,
                add_to_carts,
                checkouts_started,
                checkouts_completed
            )
            SELECT
                e.store_id,
                DATE(e.event_timestamp) AS report_date,
                COUNT(DISTINCT sul.user_id)                                      AS unique_users,
                COUNT(DISTINCT e.session_id)                                     AS sessions,
                SUM(CASE WHEN e.event_type = 'page_view'          THEN 1 ELSE 0 END) AS page_views,
                SUM(CASE WHEN e.event_type = 'add_to_cart'        THEN 1 ELSE 0 END) AS add_to_carts,
                SUM(CASE WHEN e.event_type = 'checkout_start'     THEN 1 ELSE 0 END) AS checkouts_started,
                SUM(CASE WHEN e.event_type = 'checkout_success'   THEN 1 ELSE 0 END) AS checkouts_completed
            FROM events e
            LEFT JOIN session_user_links sul ON sul.session_id = e.session_id
            WHERE DATE(e.event_timestamp) = ?
            GROUP BY e.store_id, DATE(e.event_timestamp)
            """,
            (date_str,),
        )
        conn.commit()

    logger.info("Aggregates refreshed", extra={"date": date_str})


async def run_aggregation_worker() -> None:
    """
    Ejecuta el ciclo de agregación cada AGGREGATION_INTERVAL segundos.
    Actualiza hoy y ayer para capturar eventos que llegan tarde.
    """
    logger.info("Aggregation worker started")
    while True:
        await asyncio.sleep(AGGREGATION_INTERVAL)
        today = date.today()
        yesterday = today - timedelta(days=1)
        for target_date in [yesterday, today]:
            try:
                await asyncio.get_event_loop().run_in_executor(
                    None, _refresh_aggregates, target_date
                )
            except Exception as exc:
                logger.error(
                    "Aggregation failed",
                    extra={"date": target_date.isoformat(), "error": str(exc)},
                )
