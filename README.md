# Escalafy Analytics Pipeline

Pipeline de ingesta y reporting de eventos para tiendas e-commerce.

---

## Arquitectura

```
[JS Snippet] → POST /events → [FastAPI API] → [asyncio.Queue] → [Consumer Worker] → [SQLite]
                                                                         ↑
                                                              [Identity Worker] (cada 30s)
                                                              [Aggregation Worker] (cada 60s)
                                                                         ↓
                                              GET /stores/{id}/report ← [daily_aggregates]
                                              GET /conversions/{id}/journey ← [events + session_user_links]
```

### Componentes

**API de Ingesta (`app/main.py`)**
Recibe eventos vía HTTP, los valida con Pydantic y los encola inmediatamente. Nunca bloquea en procesamiento. Responde `202 Accepted` en microsegundos.

**Consumer Worker (`app/consumer.py`)**
Loop asyncio que drena la cola en batches de 50 eventos y los escribe en SQLite. Corre en paralelo con la API dentro del mismo proceso.

**Identity Worker (`app/identity.py`)**
Corre cada 30 segundos. Resuelve sesiones anónimas en perfiles de usuario usando IP y checkout_id como señales de identidad.

**Aggregation Worker (`app/aggregation.py`)**
Corre cada 60 segundos. Pre-computa métricas diarias de funnel por tienda en la tabla `daily_aggregates`. Hace que el endpoint de reporte sea O(días) en vez de O(eventos).

---

## Modelo de datos

### `events`
Tabla central. Cada evento raw que llega del snippet JS. Tiene un `idempotency_key` (SHA-256) para prevenir duplicados.

### `users`
Un perfil de usuario por cada `(store_id, user_ip)` único. Construido por el identity worker.

### `session_user_links`
Mapea `session_id → user_id`. Permite contar usuarios únicos y reconstruir journeys.

### `daily_aggregates`
Métricas de funnel pre-computadas por `(store_id, fecha)`. El endpoint de reporte lee de acá — nunca de eventos raw.

---

## Cómo correr localmente

### Requisitos
- Docker Desktop instalado y corriendo

### Pasos

```bash
# 1. Clonar el repositorio
git clone https://github.com/sergiofabianlamas/Escalafy.git
cd Escalafy

# 2. Levantar todo
docker compose up --build

# 3. Verificar que está funcionando
curl http://localhost:8000/health
```

La API queda disponible en `http://localhost:8000`.
La documentación interactiva (Swagger) en `http://localhost:8000/docs`.

---

## Endpoints

### Ingesta
```
POST /events              — Ingesta un evento individual
POST /events/batch        — Ingesta hasta 100 eventos
GET  /health              — Estado del servicio
```

### Reporting
```
GET /stores/{store_id}/report?from=2024-01-01&to=2024-01-31
GET /conversions/{checkout_id}/journey
```

---

## Sistema de colas: elección y trade-offs

**Elección para este test:** `asyncio.Queue` en memoria.

**Por qué:** Zero infraestructura adicional. Funciona out-of-the-box y es suficiente para demostrar el pipeline completo.

**Limitación principal:** Los eventos en la cola se pierden si el proceso se reinicia. No hay persistencia.

**Qué usaría en producción:**

| Opción | Cuándo usarla |
|--------|---------------|
| **Redis Streams** | Hasta ~500k eventos/día. Fácil de operar, persistente, soporta consumer groups. Sería mi primera elección para Escalafy hoy. |
| **Apache Kafka** | Cuando superen el millón de eventos/día consistentemente. Mayor throughput, retención larga, replay de eventos. Más complejo de operar. |

---

## Garantía de entrega at-least-once

Con `asyncio.Queue`:
- Los eventos se mantienen en cola hasta ser escritos exitosamente en la DB.
- Si el consumer falla a mitad de un batch, los eventos NO commiteados siguen en la cola y se reintentarán.
- **Gap documentado:** Si el proceso completo se cae, los eventos en RAM se pierden. En producción esto se resuelve con Redis Streams o Kafka (persistentes).

Con la DB:
- `INSERT OR IGNORE` + `idempotency_key` garantizan que procesar el mismo evento dos veces no genera duplicados.

---

## Performance de lectura

El endpoint `/stores/{id}/report` lee de `daily_aggregates` — una tabla pre-computada con una fila por (tienda, día). Para un rango de 30 días, lee exactamente 30 filas independientemente del volumen de eventos.

El endpoint `/conversions/{id}/journey` usa índices en `session_id`, `event_object_id` y `user_id` para resolver el journey en O(log n).

En producción agregaría:
- Cache Redis con TTL de 5 minutos frente al endpoint de reporte
- PostgreSQL con materialized views en vez de SQLite
- Read replicas para separar carga de lectura/escritura

---

## Una cosa que cambiaría con más tiempo

Reemplazaría SQLite por **PostgreSQL** y la cola en memoria por **Redis Streams**.

SQLite es excelente para este test pero tiene limitaciones de concurrencia para escrituras paralelas. PostgreSQL con `asyncpg` permite múltiples consumer workers corriendo en paralelo, lo cual es necesario para manejar los picos de Black Friday mencionados en el enunciado.

---

## Load testing

```bash
pip install requests
python load_test_example.py http://localhost:8000 --duration 60 --target-rps 20
```
