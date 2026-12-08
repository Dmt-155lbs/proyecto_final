FROM python:3.11-slim

# git lo necesita dbt deps para instalar paquetes desde repositorios.
RUN apt-get update \
    && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

WORKDIR /dbt
ENV DBT_PROFILES_DIR=/dbt

# El proyecto se copia dentro de la imagen para que Kestra pueda ejecutarlo
# sin montar carpetas del host. En desarrollo, docker-compose monta ./dbt
# encima de /dbt, asi que se trabaja siempre con los archivos en vivo.
# Tras cambiar modelos, reconstruir con:  docker compose build dbt
COPY . /dbt

CMD ["dbt", "--version"]
