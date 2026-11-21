-- Inicialización de la base de datos del laboratorio de concurrencia.
-- Lo ejecuta el contenedor "init" antes de que arranquen los workers.

-- Se borran las tablas para que cada ejecución empiece desde cero.
DROP TABLE IF EXISTS result;
DROP TABLE IF EXISTS input;

-- Cola de tareas: cada fila es un dato que algún worker debe procesar.
CREATE TABLE input (
    id          SERIAL PRIMARY KEY,
    description TEXT NOT NULL,
    status      VARCHAR(20) NOT NULL DEFAULT 'pending'
                CHECK (status IN ('pending', 'in_process', 'processed'))
);

-- Tabla común donde todos los workers escriben sus resultados.
-- El id lo genera la BD (SERIAL): ningún worker calcula "último id + 1".
CREATE TABLE result (
    id                SERIAL PRIMARY KEY,
    input_id          INT NOT NULL REFERENCES input(id),
    worker_identifier VARCHAR(50) NOT NULL,
    result            TEXT NOT NULL,
    date              TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 200 registros de prueba, todos en estado 'pending'.
-- (~25 s de ejecución con 5 workers: alcanza para tomar capturas.)
INSERT INTO input (description)
SELECT 'Tarea ' || n
FROM generate_series(1, 200) AS n;
