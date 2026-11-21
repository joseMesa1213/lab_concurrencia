# Informe técnico — Concurrencia con contenedores

**Asignatura:** Sistemas Operativos · **Laboratorio 3**
**Autor:** Jose David Mesa Roldan · **Fecha:** 21 de noviembre de 2026

---

## 1. Introducción

El objetivo del laboratorio es construir un sistema donde **varios procesos independientes (contenedores) trabajan al mismo tiempo sobre recursos compartidos** sin producir duplicados, pérdidas ni corrupción de datos. Los recursos compartidos son una base de datos y un archivo en un volumen común.

Cada contenedor es un *worker* que repite este ciclo:

1. Toma una tarea pendiente que ningún otro worker tenga.
2. La procesa.
3. Guarda el resultado en una tabla común.
4. Escribe una línea en un archivo compartido.

**Tecnologías:**

| Componente | Tecnología |
|---|---|
| Orquestación | Docker Compose |
| Base de datos | PostgreSQL 16 |
| Workers | Python 3.12 + psycopg 3 |
| Lock de archivo | `fcntl.flock` (llamada al sistema `flock` de Linux) |

---

## 2. Arquitectura del sistema

```
                 ┌──────────────────────────┐
                 │   db  (PostgreSQL 16)    │
                 │  tablas: input, result   │
                 └────────────▲─────────────┘
          1. healthcheck OK   │   conexiones concurrentes (TCP 5432)
                 ┌────────────┴─────────────┐
                 │ init (psql -f init.sql)  │──► crea tablas + 200 tareas, termina
                 └────────────┬─────────────┘
          2. init terminó OK  │
   ┌──────────┬──────────┬────┴─────┬──────────┬──────────┐
   │ worker-1 │ worker-2 │ worker-3 │ worker-4 │ worker-5 │   (deploy.replicas: 5)
   └────┬─────┴────┬─────┴────┬─────┴────┬─────┴────┬─────┘
        └──────────┴────── flock ───────┴──────────┘
                              ▼
               volumen compartido ./shared/results.log
```

**Servicios** ([docker-compose.yml](docker-compose.yml)):

| Servicio | Función | Arranca cuando… |
|---|---|---|
| `db` | Base de datos compartida. Tiene un *healthcheck* con `pg_isready` | — |
| `init` | Ejecuta [db/init.sql](db/init.sql) y termina | `db` está *healthy* |
| `worker` ×5 | Trabajadores concurrentes ([worker/worker.py](worker/worker.py)) | `init` terminó con código 0 |

El orden de arranque lo garantiza Compose con `depends_on` + `condition`, sin `sleep` ni reintentos manuales. La cantidad de workers se cambia con un solo número (`replicas`) o con `docker compose up --scale worker=N`.

**Estructura del repositorio:**

```
├── docker-compose.yml
├── db/init.sql            # tablas + datos de prueba
├── worker/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── worker.py
├── evidencia.sh           # ejecuta todo y guarda la evidencia
├── evidencia/             # resultados de la ejecución
└── shared/                # volumen compartido (results.log)
```

---

## 3. Reparto del trabajo entre contenedores

La tabla `input` funciona como una **cola de tareas compartida**. Cada fila pasa por tres estados:

```
pending ──(un worker la reclama)──► in_process ──(resultado guardado)──► processed
```

No hay un coordinador central ni una asignación fija de rangos por worker. Cada worker **reclama dinámicamente** la siguiente tarea libre. Esto tiene dos ventajas:

- **Balanceo automático:** un worker que termina rápido toma más tareas.
- **Escalabilidad:** agregar workers no requiere cambiar el código.

En la ejecución con 200 tareas el reparto quedó así: **40, 39, 45, 40 y 36** tareas por worker (ver sección 7).

---

## 4. Mecanismos usados para evitar condiciones de carrera

Una **condición de carrera** ocurre cuando el resultado depende del orden, no controlado, en que los procesos acceden a un recurso compartido. En este sistema se identificaron tres riesgos:

| # | Riesgo | Qué pasaría sin control | Mecanismo usado |
|---|---|---|---|
| 1 | Dos workers leen la misma tarea `pending` | La tarea se procesa dos veces y queda un resultado duplicado | Lock de fila: `SELECT … FOR UPDATE SKIP LOCKED` |
| 2 | Calcular el id como "último id + 1" | Dos workers leen el mismo máximo e insertan el mismo id, lo que produce una colisión o un error | Autoincremental de la BD: `SERIAL` |
| 3 | Varios workers escriben en el mismo archivo a la vez | Líneas mezcladas o cortadas: el archivo se corrompe | Lock exclusivo de archivo: `flock(LOCK_EX)` |

### 4.1 Lectura exclusiva: `FOR UPDATE SKIP LOCKED`

```python
with conn.transaction():                      # BEGIN
    row = conn.execute("""
        SELECT id, description FROM input
        WHERE status = 'pending'
        ORDER BY id
        LIMIT 1
        FOR UPDATE SKIP LOCKED
    """).fetchone()
    if row is None:
        return None
    conn.execute("UPDATE input SET status = 'in_process' WHERE id = %s", (row[0],))
                                              # COMMIT (al salir del with)
```

- `FOR UPDATE` adquiere un **lock exclusivo sobre la fila** seleccionada. Ninguna otra transacción puede bloquearla ni modificarla hasta el `COMMIT`.
- `SKIP LOCKED` hace que, si la fila ya está bloqueada por otro worker, la consulta **la salte y tome la siguiente libre** en vez de quedarse esperando. Así los workers no se bloquean entre sí.
- Dentro de la misma transacción la fila pasa a `in_process`. Después del `COMMIT` el lock se libera, pero la fila ya no cumple `status = 'pending'`, así que ningún otro worker la vuelve a seleccionar.

> **Nota:** el enunciado trae `WHERE status = 'pedning'`. Con ese error ningún worker encontraría tareas. Se corrigió a `'pending'`.

### 4.2 Escritura exclusiva en el archivo compartido: `flock`

```python
with open(LOG_FILE, "a") as f:
    fcntl.flock(f, fcntl.LOCK_EX)    # espera hasta tener el lock exclusivo
    try:
        f.write(line + "\n")
        f.flush()
    finally:
        fcntl.flock(f, fcntl.LOCK_UN)
```

`flock` es un lock del **kernel de Linux** asociado al archivo. Como los 5 contenedores montan el mismo directorio del host, el lock es efectivo **entre contenedores**: mientras un worker escribe, los demás esperan su turno. La **sección crítica** se mantiene mínima (una escritura corta y un `flush`), y el `finally` garantiza que el lock se libere aunque ocurra un error.

---

## 5. Manejo del autoincremental en la base de datos

```sql
CREATE TABLE result (
    id                SERIAL PRIMARY KEY,
    input_id          INT NOT NULL REFERENCES input(id),
    worker_identifier VARCHAR(50) NOT NULL,
    result            TEXT NOT NULL,
    date              TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

```python
INSERT INTO result (input_id, worker_identifier, result) VALUES (%s, %s, %s) RETURNING id
```

- El worker **nunca envía el `id`**. Lo genera PostgreSQL con una **secuencia** (`nextval('result_id_seq')`).
- `nextval` es **atómico**: aunque varios workers inserten en el mismo instante, cada llamada recibe un número distinto. No hace falta que el programador ponga ningún lock.
- La alternativa insegura (`SELECT max(id) + 1` y luego `INSERT`) son **dos operaciones separadas**. Entre ellas otro worker puede leer el mismo máximo, y ahí está la condición de carrera.
- `RETURNING id` devuelve el id generado para registrarlo en el log, sin hacer una segunda consulta.
- La fecha también la asigna la BD (`DEFAULT CURRENT_TIMESTAMP`), así que todos los registros usan el mismo reloj.

Las secuencias de Postgres no retroceden si una transacción hace *rollback*, por lo que podrían quedar huecos en la numeración. Esto es intencional: garantiza **unicidad** sin bloquear a los demás. En las ejecuciones realizadas no hubo errores, y los ids quedaron consecutivos del 1 al 200.

---

## 6. Manejo de la concurrencia sobre la base de datos

**Transacciones cortas.** Cada worker abre dos transacciones por tarea:

| Transacción | Contenido | Duración |
|---|---|---|
| Reclamar | `SELECT … FOR UPDATE SKIP LOCKED` + `UPDATE → in_process` | milisegundos |
| Guardar | `INSERT INTO result` + `UPDATE → processed` | milisegundos |

El **procesamiento (0,2–1 s) ocurre fuera de cualquier transacción**. Así el lock de fila no se mantiene mientras se procesa, y los demás workers nunca quedan bloqueados esperando.

**Atomicidad.** La inserción del resultado y el cambio a `processed` van en **la misma transacción**: o se aplican las dos o ninguna. Nunca puede quedar un resultado guardado con la tarea sin marcar, ni una tarea marcada sin su resultado.

**Gestión explícita de transacciones.** La conexión se abre con `autocommit=True` y cada transacción se delimita explícitamente con `with conn.transaction()`, que equivale a `BEGIN … COMMIT`, o a `ROLLBACK` si ocurre una excepción. De esta forma el alcance de cada transacción se ve directamente en el código.

**Integridad garantizada por la BD:**
- `REFERENCES input(id)`: no se puede guardar un resultado de una tarea inexistente.
- `CHECK (status IN (...))`: solo se aceptan los tres estados válidos.
- `NOT NULL` en los campos obligatorios.

---

## 7. Resultados obtenidos

La ejecución se hizo con `./evidencia.sh`, con **5 workers y 200 tareas**. Los archivos completos están en [evidencia/](evidencia/).

### 7.1 Contenedores ejecutándose simultáneamente

([evidencia/contenedores.txt](evidencia/contenedores.txt))

```
NAME                    SERVICE   STATUS
laboratorio3-db-1       db        Up 7 seconds
laboratorio3-init-1     init      Exited (0) 3 seconds ago
laboratorio3-worker-1   worker    Up 3 seconds
laboratorio3-worker-2   worker    Up 3 seconds
laboratorio3-worker-3   worker    Up 3 seconds
laboratorio3-worker-4   worker    Up 3 seconds
laboratorio3-worker-5   worker    Up 3 seconds
```

`init` ya terminó correctamente y los 5 workers están en ejecución al mismo tiempo.

_[Captura: `docker compose ps` durante la ejecución]_

_[Captura: `docker stats` durante la ejecución]_

### 7.2 Integridad de los datos

([evidencia/consultas.txt](evidencia/consultas.txt))

| Verificación | Resultado |
|---|---|
| Tareas en estado `processed` | **200 / 200** |
| Resultados insertados | 200 |
| `input_id` distintos en `result` | 200 |
| **Duplicados** | **0** |
| **Registros perdidos** | **0** |
| Rango de ids (`SERIAL`) | 1 – 200, sin colisiones |
| Líneas en `results.log` | 200, todas con el formato correcto (validadas con una expresión regular) |

### 7.3 Reparto y simultaneidad

| Worker | Tareas procesadas | Primera inserción | Última inserción |
|---|---|---|---|
| `2d01825ef247` | 40 | 23:17:25.678 | 23:17:49.234 |
| `8303e66b77f4` | 39 | 23:17:25.612 | 23:17:49.048 |
| `86a7bb8cd7fd` | 45 | 23:17:25.621 | 23:17:49.103 |
| `b153048c4a14` | 40 | 23:17:25.468 | 23:17:49.065 |
| `ca62e6d1f907` | 36 | 23:17:25.638 | 23:17:49.053 |

Los cinco workers trabajaron **en paralelo durante los mismos ~24 segundos**: sus intervalos de actividad se superponen casi por completo.

### 7.4 Inserciones intercaladas

```
 id | input_id | worker_identifier |            date
----+----------+-------------------+----------------------------
  1 |        3 | b153048c4a14      | 2026-11-21 23:17:25.467642
  2 |        4 | 8303e66b77f4      | 2026-11-21 23:17:25.612009
  3 |        2 | 86a7bb8cd7fd      | 2026-11-21 23:17:25.6206
  4 |        1 | ca62e6d1f907      | 2026-11-21 23:17:25.638209
  5 |        5 | 2d01825ef247      | 2026-11-21 23:17:25.678185
  6 |        9 | ca62e6d1f907      | 2026-11-21 23:17:25.955647
  7 |       10 | 2d01825ef247      | 2026-11-21 23:17:26.094086
```

Los ids consecutivos de `result` pertenecen a **workers distintos**, y el orden de inserción **no coincide** con el orden de `input_id`. El primer resultado guardado fue el de la tarea 3, no el de la tarea 1. Esto muestra que las escrituras fueron realmente concurrentes y que el orden lo decidió la ejecución, no el código.

### 7.5 Logs concurrentes

([evidencia/logs_workers.txt](evidencia/logs_workers.txt))

```
worker-2  | 23:17:25.214 [2d01825ef247] tomó input 5
worker-3  | 23:17:25.473 [b153048c4a14] guardó input 3 -> result 1
worker-3  | 23:17:25.475 [b153048c4a14] tomó input 6
worker-4  | 23:17:25.617 [8303e66b77f4] guardó input 4 -> result 2
worker-4  | 23:17:25.620 [8303e66b77f4] tomó input 7
worker-1  | 23:17:25.623 [86a7bb8cd7fd] guardó input 2 -> result 3
worker-1  | 23:17:25.624 [86a7bb8cd7fd] tomó input 8
worker-5  | 23:17:25.641 [ca62e6d1f907] guardó input 1 -> result 4
```

### 7.6 Archivo compartido protegido con `flock`

([evidencia/results.log](evidencia/results.log))

```
23:17:25.472 | worker=b153048c4a14 | input=3 | result_id=1 | TAREA 3 [f29acbe3]
23:17:25.617 | worker=8303e66b77f4 | input=4 | result_id=2 | TAREA 4 [e1f0330f]
23:17:25.622 | worker=86a7bb8cd7fd | input=2 | result_id=3 | TAREA 2 [b328ddfb]
23:17:25.641 | worker=ca62e6d1f907 | input=1 | result_id=4 | TAREA 1 [072e777e]
```

Hay escrituras separadas por apenas 5 ms (líneas 2 y 3) y aun así ninguna línea quedó mezclada ni cortada.

---

## 8. Dificultades encontradas

| Dificultad | Causa | Solución |
|---|---|---|
| `psql: error: /init.sql: Permission denied` en el contenedor `init` | **SELinux** (Fedora) impide que los contenedores lean archivos del host que no tienen la etiqueta adecuada | Se agregó la opción `:z` a los volúmenes (`./db/init.sql:/init.sql:ro,z`), que reetiqueta el archivo para uso de contenedores |
| `docker compose up` no terminaba después de que los workers acababan | El servicio `db` sigue en ejecución, y Compose espera mientras haya algún servicio activo | En el script se usa `docker compose up -d` + `docker compose wait worker` |
| `results.log` acumulaba líneas de ejecuciones anteriores | `init.sql` reinicia la BD en cada corrida, pero el archivo del volumen persiste | `evidencia.sh` vacía el archivo antes de cada ejecución |
| Error en el SQL del enunciado (`'pedning'`) | Error tipográfico | Se usó `'pending'` y se añadió un `CHECK` sobre `status` para detectar errores de este tipo |
| La primera prueba duraba ~6 s, muy poco para tomar capturas | Solo había 50 tareas | Se subió a 200 tareas (~25 s de ejecución) |
| El IDE marcaba un error de sintaxis en `generate_series(...) AS n` | El linter SQL del editor es genérico, no específico de PostgreSQL | Falsa alarma: PostgreSQL ejecuta la sentencia sin problemas |

---

## 9. Conclusiones

- Con **5 contenedores concurrentes y 200 tareas** no hubo **duplicados, pérdidas, colisiones de id ni corrupción** en la base de datos ni en el archivo compartido.
- Cada riesgo se resolvió con el **mecanismo de sincronización adecuado a su recurso**: locks de fila en la BD (`FOR UPDATE SKIP LOCKED`), secuencias atómicas para los ids (`SERIAL`) y un lock exclusivo del kernel para el archivo (`flock`).
- Delegar en la base de datos lo que ya resuelve de forma atómica (autoincremental, transacciones, integridad referencial) da un sistema **más simple y más seguro** que implementar esa coordinación a mano.
- Mantener las **secciones críticas y transacciones lo más cortas posible** permite que los workers trabajen en paralelo sin bloquearse entre sí.

**Trabajo futuro:**
- Usar varios hilos por worker sincronizados con un mutex (`threading.Lock`) o un semáforo.
- Agregar un modo sin protecciones para provocar y medir las condiciones de carrera y compararlas con la versión segura.

---

## Anexo: cómo ejecutar

```bash
./evidencia.sh          # levanta todo, espera, guarda la evidencia y baja los contenedores
# o manualmente:
docker compose up -d --build
docker compose logs -f worker
docker compose down
```
