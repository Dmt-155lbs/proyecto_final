# monitoreo/

| Archivo | Qué es |
|---|---|
| `deriva.py` | PSI de features numéricas y categóricas; KS y chi² con su tamaño de efecto como respaldo; calidad de datos y diagnóstico del tipo de deriva. |
| `alertas.py` | Catálogo de las 10 alertas (métrica, umbral, ventana, severidad, a quién va, qué acción dispara) y función `evaluar`. |
| `calibrar_umbrales.py` | Calcula los umbrales con lotes de 3 días de octubre: sin deriva y con la deriva ×1.5 simulada. Escribe `umbrales.json` y `calibracion_lotes_octubre.csv`. |
| `umbrales.json` | Umbrales que usa la producción. |
| `referencia.parquet` | 200 000 filas del entrenamiento con sus predicciones: la distribución de referencia del PSI. |

La simulación de deriva sobre los datos del proyecto y la elección de los umbrales están en `notebooks/07_analisis_monitoreo.ipynb`. Ahí se distingue la deriva de datos (cambian las entradas, PSI) de la deriva conceptual (cambia la relación con el target: sube el costo y el MAE del lote frente al promedio y la sd de la CV). El resultado lote por lote de la simulación de noviembre está en `notebooks/06_simulacion_produccion.ipynb`.

Las alertas del **servicio** (latencia, errores, estaciones no vistas, respaldo activo) se calculan dentro de la API, en `GET /metricas`; ver `docs/despliegue.md`.
