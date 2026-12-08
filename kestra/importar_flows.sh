#!/bin/sh
# Importa (o actualiza) todos los flujos de Kestra desde el repositorio.
#   PSet #2 -> kestra/flows/ingesta        (namespace proyecto.ingesta)
#              kestra/flows/transformacion (namespace proyecto.transformacion)
#   PSet #4 -> kestra/*.yml                (namespace proyecto.produccion)
#
# Uso (Git Bash en Windows: anteponer MSYS_NO_PATHCONV=1):
#     docker compose exec kestra sh /app/proyecto/importar_flows.sh
set -e
if [ -z "$KESTRA_ADMIN_EMAIL" ] || [ -z "$KESTRA_ADMIN_PASSWORD" ]; then
    echo "ERROR: define KESTRA_ADMIN_EMAIL y KESTRA_ADMIN_PASSWORD en el .env" >&2
    exit 2
fi
USUARIO="$KESTRA_ADMIN_EMAIL:$KESTRA_ADMIN_PASSWORD"

# el comando exige una carpeta por namespace: los flujos del PSet #4 se copian a una temporal
rm -rf /tmp/flujos_produccion && mkdir -p /tmp/flujos_produccion
cp /app/proyecto/*.yml /tmp/flujos_produccion/

for par in "proyecto.ingesta:/app/proyecto/flows/ingesta" \
           "proyecto.transformacion:/app/proyecto/flows/transformacion" \
           "proyecto.produccion:/tmp/flujos_produccion"; do
    ns="${par%%:*}"
    carpeta="${par#*:}"
    echo "==> $ns  ($carpeta)"
    sh /app/kestra flow namespace update "$ns" "$carpeta" --no-delete --user "$USUARIO"
done
