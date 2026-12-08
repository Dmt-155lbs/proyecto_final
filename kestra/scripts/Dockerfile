# Imagen de ingesta: la usan los tasks de Kestra para correr los scripts Python.
FROM python:3.11-slim

WORKDIR /app

# Las dependencias se copian e instalan ANTES del codigo fuente para que Docker
# reutilice la capa de pip cuando solo cambian los scripts.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY *.py ./

ENV DIR_TMP=/app/data/tmp
RUN mkdir -p /app/data/tmp

CMD ["python", "--version"]
