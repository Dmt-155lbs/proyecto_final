# Imagen de las tareas de Kestra del PSet #4 (prediccion por lotes, monitoreo,
# reentrenamiento). Mismo codigo que el repo: src/, monitoreo/, scripts/, api/.
#   docker compose build tareas
FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY api/requirements.txt api/requirements.txt
COPY docker/requirements-tareas.txt docker/requirements-tareas.txt
RUN pip install --no-cache-dir -r api/requirements.txt -r docker/requirements-tareas.txt
COPY src/ src/
COPY monitoreo/ monitoreo/
COPY api/ api/
COPY scripts/ scripts/
COPY sql/ sql/
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app
CMD ["python", "--version"]
