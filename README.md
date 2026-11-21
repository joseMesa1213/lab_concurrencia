# Concurrencia con contenedores

Laboratorio 3 de Sistemas Operativos. Cinco *workers* en contenedores procesan tareas al mismo tiempo sobre una base de datos PostgreSQL compartida y un archivo compartido, sin duplicados, pérdidas ni corrupción.

- **Lectura sin colisiones:** `SELECT … FOR UPDATE SKIP LOCKED`
- **Ids únicos:** `SERIAL` (autoincremental de la BD)
- **Archivo compartido:** `flock(LOCK_EX)`

📄 Informe técnico: [informe.md](informe.md)

## Requisitos
- Docker con Compose v2 (o Podman Compose)

## Ejecución

```bash
./evidencia.sh
```

Este script levanta el sistema, espera a que terminen los workers, guarda la evidencia en `evidencia/` y baja los contenedores.

Para ejecutarlo de forma manual:

```bash
docker compose up -d --build
docker compose logs -f worker
docker compose down
```

Para cambiar la cantidad de workers: `docker compose up -d --scale worker=10`.

## Estructura

```
├── docker-compose.yml     # db + init + worker (×5)
├── db/init.sql            # tablas + 200 tareas de prueba
├── worker/                # código del worker (Python)
├── evidencia.sh           # ejecución + recolección de evidencia
├── evidencia/             # resultados de una ejecución
└── informe.md
```
