"""
Gestión de conexión a la base de datos.

Usamos SQLite por simplicidad en este entorno de prueba.
En producción, sería PostgreSQL con asyncpg o psycopg3,
usando un pool de conexiones asíncronas adecuado (ej. asyncpg.create_pool).

El pool de conexiones aquí se implementa mediante check_same_thread=False de SQLite
más un threading.Lock para serializar las escrituras de forma segura entre hilos.
"""

from __future__ import annotations

import sqlite3
import threading
from pathlib import Path

from app.logger import get_logger

logger = get_logger("database")

# Ruta al archivo de base de datos SQLite dentro del contenedor
DB_PATH = Path("/data/escalafy.db")

# Conexión a nivel de módulo — reutilizada entre llamadas (pool simple para SQLite)
_connection: sqlite3.Connection | None = None
_lock = threading.Lock()


def get_connection() -> sqlite3.Connection:
    """
    Retorna la conexión SQLite compartida, creándola si es necesario.
    SQLite no soporta pools de conexiones reales, pero reutilizar una única
    conexión con un lock es seguro para nuestra configuración de worker en proceso único.
    """
    global _connection
    if _connection is None:
        DB_PATH.parent.mkdir(parents=True, exist_ok=True)
        _connection = sqlite3.connect(
            str(DB_PATH),
            check_same_thread=False,  # Gestionamos la seguridad entre hilos con _lock
            detect_types=sqlite3.PARSE_DECLTYPES | sqlite3.PARSE_COLNAMES,
        )
        _connection.row_factory = sqlite3.Row  # Las filas se comportan como diccionarios
        _connection.execute("PRAGMA journal_mode=WAL")  # Mejor concurrencia
        _connection.execute("PRAGMA foreign_keys=ON")
        logger.info("Database connection established")
    return _connection


def get_lock() -> threading.Lock:
    """Retorna el lock global de escritura. Úsalo al escribir en la base de datos."""
    return _lock


def run_migrations() -> None:
    """
    Aplica el archivo de migración SQL para inicializar el esquema.
    Seguro para llamar múltiples veces — usa CREATE TABLE IF NOT EXISTS.
    """
    migration_path = Path("/app/migrations/001_initial.sql")
    if not migration_path.exists():
        # Alternativa para desarrollo local fuera de Docker
        migration_path = Path("migrations/001_initial.sql")

    conn = get_connection()
    with _lock:
        sql = migration_path.read_text()
        conn.executescript(sql)
        conn.commit()
    logger.info("Migrations applied successfully")
