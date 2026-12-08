# Imagen del servicio de prediccion. Se construye desde la RAIZ del repo:
#   docker build -f api/Dockerfile -t ecobici-api .
# El modelo NO va dentro de la imagen: se descarga al arrancar desde
# models:/ecobici-modelo@champion. Cambiar de version = mover el alias.
FROM python:3.12-slim

# LightGBM necesita OpenMP
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY api/requirements.txt api/requirements.txt
RUN pip install --no-cache-dir -r api/requirements.txt

# src/ porque el pipeline serializado referencia src.pipeline (clases propias)
COPY src/__init__.py src/config.py src/pipeline.py src/
COPY api/ api/

ENV PYTHONUNBUFFERED=1 \
    MODELO_URI=models:/ecobici-modelo@champion \
    REGISTRO_DESTINO=ninguno
EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8000/salud', timeout=4)"
CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
