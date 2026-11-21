"""Worker concurrente del laboratorio.

Repite el ciclo tomar tarea -> procesar -> guardar resultado -> escribir log
hasta que no queden tareas pendientes en la tabla input.
"""

import fcntl
import hashlib
import os
import random
import socket
import time
from datetime import datetime

import psycopg

WORKER_ID = socket.gethostname()  # coincide con el ID que muestra "docker ps"
LOG_FILE = os.environ.get("LOG_FILE", "/shared/results.log")


def now():
    return datetime.now().strftime("%H:%M:%S.%f")[:-3]


def claim_task(conn):
    """Toma una tarea pendiente que ningún otro worker tenga.

    FOR UPDATE bloquea la fila elegida y SKIP LOCKED salta las filas que
    otro worker ya bloqueó. Así dos workers nunca toman la misma tarea.
    """
    with conn.transaction():  # BEGIN ... COMMIT
        row = conn.execute(
            """
            SELECT id, description FROM input
            WHERE status = 'pending'
            ORDER BY id
            LIMIT 1
            FOR UPDATE SKIP LOCKED
            """
        ).fetchone()
        if row is None:
            return None
        conn.execute("UPDATE input SET status = 'in_process' WHERE id = %s", (row[0],))
        return row


def process(description):
    """Simula un trabajo de duración variable para que los workers se intercalen."""
    time.sleep(random.uniform(0.2, 1.0))
    digest = hashlib.sha256(description.encode()).hexdigest()[:8]
    return f"{description.upper()} [{digest}]"


def save_result(conn, input_id, result):
    """Inserta el resultado y marca la tarea como procesada, en una sola transacción.

    No se envía id ni fecha: los genera la BD (SERIAL y DEFAULT CURRENT_TIMESTAMP).
    """
    with conn.transaction():
        result_id = conn.execute(
            """
            INSERT INTO result (input_id, worker_identifier, result)
            VALUES (%s, %s, %s)
            RETURNING id
            """,
            (input_id, WORKER_ID, result),
        ).fetchone()[0]
        conn.execute("UPDATE input SET status = 'processed' WHERE id = %s", (input_id,))
    return result_id


def append_log(line):
    """Escribe una línea en el archivo compartido con un lock exclusivo (flock).

    Mientras un worker tiene el lock, los demás esperan, así que las líneas
    nunca se mezclan.
    """
    with open(LOG_FILE, "a") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        try:
            f.write(line + "\n")
            f.flush()
        finally:
            fcntl.flock(f, fcntl.LOCK_UN)


def main():
    conninfo = (
        f"host={os.environ['DB_HOST']} dbname={os.environ['DB_NAME']} "
        f"user={os.environ['DB_USER']} password={os.environ['DB_PASSWORD']}"
    )
    processed = 0
    print(f"{now()} [{WORKER_ID}] iniciado")

    # autocommit=True: las transacciones solo existen donde se abren con conn.transaction()
    with psycopg.connect(conninfo, autocommit=True) as conn:
        while (task := claim_task(conn)) is not None:
            input_id, description = task
            print(f"{now()} [{WORKER_ID}] tomó input {input_id}")

            result = process(description)
            result_id = save_result(conn, input_id, result)
            append_log(f"{now()} | worker={WORKER_ID} | input={input_id} | result_id={result_id} | {result}")

            print(f"{now()} [{WORKER_ID}] guardó input {input_id} -> result {result_id}")
            processed += 1

    print(f"{now()} [{WORKER_ID}] sin tareas pendientes. Total procesadas: {processed}")


if __name__ == "__main__":
    main()
