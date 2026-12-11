# Despliegue: patrón batch cada 15 minutos

## Decisión

Las predicciones llegan al despachador **en lote (batch)**. Cada 15 minutos, al cierre de la franja *t*, se puntúan las 682 estaciones de la red. El resultado es la lista priorizada del PSet #1: las estaciones que se quedarían sin bicis en los próximos 60 minutos, ordenadas por urgencia, con cuántas bicis reponer. El despachador atiende las *k* primeras (k = 10 camiones).

La API (FastAPI) existe igual y es la que puntúa: el flujo `produccion_lotes.yml` le manda cada lote por `POST /predecir_lote`. `POST /predecir` (una fila) queda para consultas puntuales, como "¿y esta estación?".

| Criterio | Situación en el proyecto | Patrón que favorece |
|---|---|---|
| Latencia de la decisión | Una camioneta tarda 20–30 min en llegar a una estación (supuesto del memo del PSet #2). Una predicción a 60 min sirve si está lista unos minutos después del cierre de la franja; no hace falta respuesta en milisegundos. | Batch |
| Frecuencia de datos nuevos | Los conteos de viajes y el inventario GBFS se agregan por franja de 15 min (el GBFS se captura cada 2 min, pero la OBT tiene grano de 15 min). | Batch (micro-batch de 15 min) |
| Volumen | 682 estaciones × 96 franjas = **65 472 predicciones/día**, todas a la vez. | Batch |
| Costo de una predicción desactualizada | Alto si pasa más de una franja: la ventana de 60 min ya se recorrió 25 %. | Batch frecuente, no diario |
| Naturaleza de la decisión | El top-k compara **todas** las estaciones entre sí: no se puede rankear una sola. | Batch |

## Latencia medida (laptop, 12 hilos, champion LightGBM, `uvicorn` 1 worker)

| Solicitud | p50 | Notas |
|---|---|---|
| `POST /predecir` (1 fila) | **21 ms** (p95 28 ms) | 200 solicitudes |
| `POST /predecir_lote`, 682 filas (una franja de toda la red) | **132 ms** total, 45 ms de inferencia | lo que tomaría el batch real de cada 15 min |
| `POST /predecir_lote`, 5 456 filas (8 franjas) | **533 ms** total, 120 ms de inferencia | tamaño de solicitud de la simulación |

Puntuar la red completa cuesta ~0,13 s de los 900 s que dura una franja. El margen hace innecesario un servicio online siempre disponible para la decisión principal.

## Qué se pierde con el patrón descartado (online)

- **Lo que daría online:** una predicción recalculada en el momento en que el despachador la pide, con el inventario GBFS de *ese* minuto, no el del cierre de la franja. Con batch se acepta un desfase de hasta 15 min en el inventario. En la OBT, el p99 de salidas en una franja de 15 min es 6 bicis: el desfase rara vez cambia la decisión.
- **Lo que cuesta online:** un servicio disponible 24/7 con su monitoreo de latencia, y un ranking que de todos modos necesita las 682 estaciones (682 llamadas por consulta, o un endpoint de lote, que es batch con otro nombre).

## Qué tendría que cambiar para que online fuera el adecuado

- Que la acción dejara de ser un ranking de toda la red. Por ejemplo, una app para el **usuario** que pregunta "¿habrá bici en esta estación cuando llegue?": la consulta es de una estación, la latencia que importa es la de la app (< 300 ms) y el volumen depende de los usuarios.
- Que los datos llegaran como eventos (cada viaje en tiempo real por streaming) y el despachador decidiera por estación, no por lista.

## Código vs modelo

- **El código se despliega automáticamente:** `cd.yml` publica la imagen de la API en GHCR con el hash del commit cuando `main` pasa CI.
- **El modelo no.** Lo promueve una persona moviendo el alias `champion` en MLflow, después de la regla de promoción y la pausa de aprobación de `reentrenamiento.yml`. La API revisa el alias cada 30 s y recarga sin reconstruir la imagen.

**Por qué.** Un cambio de código se valida con pruebas deterministas. Un modelo nuevo cambia decisiones operativas (a dónde van los camiones) y su calidad solo se valida con datos recientes, con un criterio de negocio y con alguien que responda por el cambio.

## Cómo se pasa a una versión nueva y cómo se vuelve a la anterior

La API carga `models:/ecobici-modelo@champion`, nunca un archivo copiado a mano. Revisa a qué versión apunta el alias cada 30 s (`MODELO_REFRESCO_S`). `POST /recargar`, con el header `X-Token`, fuerza la recarga al instante. `GET /modelo` dice qué versión y qué `run_id` está sirviendo.

| Acción | Cómo | Evidencia |
|---|---|---|
| Versión nueva | `kestra/reentrenamiento.yml` registra el challenger con el alias `challenger`. Si la regla de promoción lo recomienda, el flujo se pausa hasta que una persona aprueba. `python -m src.reentrenar promover` mueve entonces `champion` a la versión nueva y deja la anterior con el alias `anterior`. | v1 → v3 y v3 → v4 en la simulación de noviembre (`docs/reentrenamientos_snowflake.csv`, con el comentario de quien aprobó) |
| Volver a la anterior | `python -m src.reentrenar rollback --version <n>` mueve el alias `champion` de vuelta. La API lo toma en ≤ 30 s, o al instante con `POST /recargar`. No se reconstruye ni se reinicia la imagen. | `scripts/verificar_respaldo_rollback.py rollback --a 1`: v4 → v1 → v4, y `GET /modelo` devuelve el `run_id` de cada versión |
| Sin modelo | El interruptor `POST /respaldo` (o `MODO_RESPALDO=1`) responde con la línea base, el perfil estacional. También entra solo si el modelo no carga. | `scripts/verificar_respaldo_rollback.py respaldo` |

El modelo que se sirvió primero es el elegido en el PSet #3: v1, run `c9d52966980d491491e389ef3b7cf5fa` (ver `docs/decision_modelo.md`).

## Métricas del servicio y por qué esas

| Tipo | Métrica | Dónde | Por qué esta |
|---|---|---|---|
| Sistema | Latencia p50/p95 (por solicitud y por cada 1 000 filas) | `GET /metricas`, `MONITOREO` (`tipo = sistema`) | El batch tiene 15 min de margen. Lo que importa es detectar un servicio degradado antes de que la lista llegue tarde al despachador. Hay dos alertas. La del servicio salta con p95 > 300 ms en `POST /predecir`, una sola fila, y se calcula en `GET /metricas`. La del lote salta con p95 > 2 000 ms por cada 1 000 filas de `POST /predecir_lote` (`monitoreo/umbrales.json`). |
| Sistema | Disponibilidad (fracción de solicitudes sin 5xx) y tasas 4xx/5xx | `GET /metricas`, `MONITOREO` | Un 5xx significa una franja sin lista. Un 4xx significa entradas que el pipeline de datos dejó de producir bien. Alertas: 5xx > 1 %, 4xx > 5 %. |
| Datos | Fracción de estaciones no vistas en el entrenamiento | `GET /metricas` | La red cambia (altas y bajas de estaciones) y el modelo no tiene historia de una estación nueva. Alerta: > 1 %. |
| Modelo (al instante) | Distribución de las predicciones y tasa de cada decisión (`reponer`, `sin_accion`, `sin_inventario`) | `MONITOREO` (`tipo = modelo`) | El target llega una hora después. Un cambio brusco en cuántas estaciones se mandan a reponer es la señal temprana disponible. |
| Modelo (con retraso) | Costo 3:1, MAE, bicis no anticipadas y recall@10 del lote anterior | `MONITOREO` (`tipo = desempeno` y `negocio`) | Es la métrica con la que se eligió el modelo (PSet #3) y la que dispara el reentrenamiento: costo > 2.898 en 2 lotes seguidos. |

Las alertas del servicio se calculan dentro de la API, en cada `GET /metricas`, y se registran en su log. Las de datos y desempeño las calcula `monitoreo.yml` por lote y quedan en `ALERTAS`. El catálogo completo está en `monitoreo/alertas.py`; los umbrales, en `monitoreo/umbrales.json`.
