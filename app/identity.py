"""
Worker de identidad: resuelve sesiones anónimas en perfiles de usuario.

El problema:
    Los eventos son anónimos — sin tokens de login. Solo tenemos session_id (por navegador)
    y user_ip. Necesitamos unir sesiones en recorridos de usuario coherentes.

Reglas de resolución (según la especificación):
    1. Dos sesiones con el mismo user_ip → mismo usuario
    2. Dos sesiones con el mismo checkout_id (event_object_id en
       checkout_start o checkout_success) → mismo usuario

Decisiones de diseño:
    - Tabla users: una fila por identidad de usuario resuelta (clave por tienda + ip)
    - Tabla session_user_links: mapea session_id → user_id
    - Este worker se ejecuta periódicamente y es seguro ejecutarlo concurrentemente con
      el consumer porque solo LEE de la tabla events y solo ESCRIBE en users/session_user_links — sin superposición.

Compromiso:
    La identidad basada en IP es imperfecta (IPs compartidas, proxies, NAT). En producción
    agregaríamos señales adicionales: huella digital en localStorage, email después del
    checkout, etc. Para este ejercicio, IP + checkout_id es la especificación.
"""

from __future__ import annotations

import asyncio

from app.database import get_connection, get_lock
from app.logger import get_logger

logger = get_logger("identity")

# Con qué frecuencia se ejecuta el worker de identidad (segundos)
IDENTITY_INTERVAL = 30


def _resolve_identities() -> None:
    """
    Procesa sesiones no vinculadas y las asigna a perfiles de usuario.
    Seguro para llamar repetidamente — usa INSERT OR IGNORE para idempotencia.
    """
    conn = get_connection()
    lock = get_lock()

    with lock:
        # Paso 1: Asegura que exista un perfil de usuario para cada (store_id, user_ip) distinto
        # Usamos la IP como clave de identidad canónica.
        conn.execute(
            """
            INSERT OR IGNORE INTO users (store_id, primary_ip, first_seen, last_seen)
            SELECT
                store_id,
                user_ip,
                MIN(event_timestamp),
                MAX(event_timestamp)
            FROM events
            GROUP BY store_id, user_ip
            """
        )

        # Paso 2: Actualiza last_seen para usuarios existentes
        conn.execute(
            """
            UPDATE users
            SET last_seen = (
                SELECT MAX(e.event_timestamp)
                FROM events e
                WHERE e.store_id = users.store_id
                  AND e.user_ip = users.primary_ip
            )
            """
        )

        # Paso 3: Vincula cada sesión a su perfil de usuario mediante IP
        conn.execute(
            """
            INSERT OR IGNORE INTO session_user_links (session_id, user_id, store_id)
            SELECT DISTINCT
                e.session_id,
                u.id,
                e.store_id
            FROM events e
            JOIN users u
              ON u.store_id = e.store_id
             AND u.primary_ip = e.user_ip
            """
        )

        # Paso 4: Fusiona usuarios que comparten un checkout_id entre sesiones.
        # Si la sesión A y la sesión B tocaron checkout_xyz, pertenecen
        # al mismo usuario — asigna el user_id menor como canónico.
        conn.execute(
            """
            UPDATE session_user_links
            SET user_id = (
                SELECT MIN(sul2.user_id)
                FROM session_user_links sul2
                JOIN events e2 ON e2.session_id = sul2.session_id
                JOIN events e1 ON e1.event_object_id = e2.event_object_id
                               AND e1.event_type IN ('checkout_start', 'checkout_success')
                               AND e2.event_type IN ('checkout_start', 'checkout_success')
                WHERE e1.session_id = session_user_links.session_id
            )
            WHERE session_id IN (
                SELECT DISTINCT e.session_id
                FROM events e
                WHERE e.event_type IN ('checkout_start', 'checkout_success')
            )
            """
        )

        conn.commit()

    logger.info("Identity resolution cycle complete")


async def run_identity_worker() -> None:
    """
    Ejecuta el ciclo de resolución de identidades cada IDENTITY_INTERVAL segundos.
    Diseñado para ejecutarse concurrentemente con el consumer — escriben en
    tablas diferentes por lo que no hay contención.
    """
    logger.info("Identity worker started")
    while True:
        await asyncio.sleep(IDENTITY_INTERVAL)
        try:
            await asyncio.get_event_loop().run_in_executor(None, _resolve_identities)
        except Exception as exc:
            logger.error("Identity resolution failed", extra={"error": str(exc)})
