#!/bin/sh
# Lanza el job de la OBT contra el cluster Spark del docker-compose
# (master 'spark' + worker 'spark-worker').
#
# --packages descarga el conector Spark-Snowflake desde Maven la primera vez
# y lo cachea en el volumen spark-ivy: las siguientes ejecuciones ya no
# necesitan descargarlo.
set -e

/opt/spark/bin/spark-submit \
  --master spark://spark:7077 \
  --packages net.snowflake:spark-snowflake_2.12:3.1.1 \
  --conf spark.jars.ivy=/opt/spark/.ivy2 \
  --conf spark.sql.session.timeZone=UTC \
  --driver-memory 2g \
  --executor-memory 1800m \
  /opt/proyecto/spark/jobs/construir_obt.py
