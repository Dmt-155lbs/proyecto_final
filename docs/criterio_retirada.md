# Criterios de ajuste y retirada del modelo

Cada criterio usa una métrica que **ya registra** el monitoreo: está en la tabla `ECOBICI.PRODUCCION.MONITOREO` (columnas `TIPO` y `METRICA`) o en la API (`GET /metricas`). La respuesta de "retirar" no apaga el servicio: lo pasa a **modo respaldo** con el interruptor (`POST /respaldo` con `X-Token`, o `MODO_RESPALDO=1`). En ese modo la API responde con la regla de negocio del PSet #1 (perfil estacional por estación × día × franja) e indica `respaldo: true` en cada respuesta.

| # | Condición observable | Métrica (dónde se registra) | Umbral y ventana | Respuesta |
|---|---|---|---|---|
| 1 | El modelo no le gana a la regla de negocio | `negocio / costo_modelo` vs `negocio / costo_linea_base` (MONITOREO) | costo del modelo ≥ costo de la línea base en **2 lotes seguidos, aun después de reentrenar** | **Retirar:** activar el respaldo. El equipo de modelo revisa features y datos antes de volver a promover. |
| 2 | Desempeño degradado sostenido | `negocio / costo_modelo` (MONITOREO); alerta `costo_sobre_umbral` (ALERTAS) | > 2,90 (media + 2 sd de lotes de 3 días del test) en 2 lotes seguidos | **Ajustar:** reentrenamiento automático con aprobación humana (`reentrenamiento.yml`). Si 2 reentrenamientos seguidos se rechazan, aplica el criterio 1. |
| 3 | Fuente de datos rota | `datos / faltantes_pct` por feature y `sistema / filas_sin_prediccion_pct` (MONITOREO) | > 5 % de faltantes en una feature de flujo, o > 5 % de filas sin predicción, en 1 lote | **Ajustar:** pausar las decisiones automáticas de ese lote (respaldo) hasta que ingeniería de datos corrija la ingesta. |
| 4 | Servicio no confiable | `disponibilidad` y `tasa_5xx` (MONITOREO tipo `sistema` y `GET /metricas`) | disponibilidad < 99 % o 5xx > 1 % en 1 lote | **Ajustar o retirar:** reiniciar el servicio. Si el modelo no carga, la API ya responde con el respaldo sola. |
| 5 | Trato desigual entre zonas | `subgrupo / bicis_no_anticipadas_media` por `zona` y `tamano` (MONITOREO) | el subgrupo peor atendido supera 2× al mejor durante 3 lotes | **Ajustar:** revisar el subgrupo; si persiste, reservar parte de los camiones para ese subgrupo (regla operativa, no del modelo). |

## Por qué estos umbrales

- **Criterio 1.** Es el único que vuelve a la regla anterior. Si un modelo cuesta más que la regla que reemplaza, no hay razón para seguir usándolo. Dos lotes evitan reaccionar a un lote raro, como un feriado.
- **Criterio 2.** El umbral sale de la variación entre lotes de 3 días del mes de test (`monitoreo/calibrar_umbrales.py`, notebook 07). La desviación de la CV del PSet #3 (pliegues de ~100 días) es demasiado pequeña: 3 de 10 lotes reales de octubre la superan sin que el modelo haya cambiado.
- **Criterios 3 y 4.** Son de operación. El 1 % y el 99 % son valores convencionales para un servicio interno; se revisan con el historial del tablero.

## Supervisión humana (PSet #1)

En el PSet #1 el despachador conserva la decisión final y puede sobrescribir la lista por bloqueos, obras o eventos que el modelo no ve. Se mantiene. Se agrega un segundo punto humano, la aprobación del challenger en la pausa de `reentrenamiento.yml`, porque un modelo nuevo cambia a qué estaciones van los camiones. Esa aprobación la da el responsable de operación, no solo el equipo de datos.
