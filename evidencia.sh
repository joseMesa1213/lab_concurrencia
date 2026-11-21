#!/usr/bin/env bash
# Ejecuta el sistema completo y guarda la evidencia de concurrencia en evidencia/.
set -euo pipefail
cd "$(dirname "$0")"

OUT=evidencia
SQL="docker compose exec -T db psql -U lab -d concurrencia"
mkdir -p "$OUT" shared

echo "1) Limpiando el log compartido"
: > shared/results.log

echo "2) Levantando el sistema"
docker compose up -d --build

echo "3) Estado de los contenedores mientras los workers corren"
sleep 3
docker compose ps -a | tee "$OUT/contenedores.txt"

echo "4) Esperando a que terminen los workers"
docker compose wait worker > /dev/null

echo "5) Guardando la evidencia"
# Logs de todos los workers ordenados por hora (el prefijo es el contenedor).
docker compose logs --no-color worker | sort -k3 > "$OUT/logs_workers.txt"

{
  echo "== Estados de la tabla input =="
  $SQL -c "SELECT status, count(*) FROM input GROUP BY status;"

  echo "== Duplicados, perdidos y autoincremental =="
  $SQL -c "SELECT count(*) AS resultados,
                  count(DISTINCT input_id) AS inputs_distintos,
                  count(*) - count(DISTINCT input_id) AS duplicados,
                  (SELECT count(*) FROM input) - count(DISTINCT input_id) AS perdidos,
                  min(id) AS min_id, max(id) AS max_id
           FROM result;"

  echo "== Reparto de trabajo por worker =="
  $SQL -c "SELECT worker_identifier, count(*) AS procesadas,
                  min(date) AS primera, max(date) AS ultima
           FROM result GROUP BY 1 ORDER BY 1;"

  echo "== Inserciones intercaladas (primeros 20 resultados por id) =="
  $SQL -c "SELECT id, input_id, worker_identifier, date FROM result ORDER BY id LIMIT 20;"
} > "$OUT/consultas.txt"

cp shared/results.log "$OUT/results.log"

echo "6) Bajando el sistema"
docker compose down

echo
echo "Listo. Evidencia en $OUT/:"
ls -1 "$OUT"
