# Guion del video de demostración (máx. 7 min, objetivo 6:40)

Ecobici CDMX, PSet #4. Cubre, en el orden del enunciado: infraestructura, ingesta hasta la OBT, predicción válida e inválida, rollback, lote con deriva y alerta, ciclo de reentrenamiento con aprobación, y respaldo.

Convenciones: "Pantalla" es lo que se ve; "Decir" es la narración (breve, 1 o 2 frases por escena). Los comandos se corren desde la raíz del repo, en Git Bash, con el `.env` ya completo. No muestres el `.env` ni el `ADMIN_TOKEN` en pantalla (los scripts no lo imprimen).

## Resumen de tiempos

| # | Escena | Inicio | Duración |
|---|---|---|---|
| 0 | Presentación | 0:00 | 0:15 |
| 1 | `docker compose up` | 0:15 | 0:45 |
| 2 | Ingesta hasta la OBT (Kestra, dbt, Spark) | 1:00 | 1:15 |
| 3 | Predicción válida y entrada inválida (422) | 2:15 | 0:55 |
| 4 | Rollback de versión | 3:10 | 0:40 |
| 5 | Lote con deriva dispara alerta | 3:50 | 0:55 |
| 6 | Reentrenamiento con pausa de aprobación y cambio de modelo | 4:45 | 1:30 |
| 7 | Interruptor de respaldo | 6:15 | 0:25 |
| 8 | Cierre | 6:40 | 0:15 |

Total: 6:55. Si te pasas, recorta la escena 2 (muestra solo el resultado) o acelera con corte la espera del entrenamiento de la escena 6.

## Antes de grabar (pre-ejecutar)

Haz todo esto un rato antes, para que el video solo muestre lo corto.

1. **Stack y flujos listos.** Imágenes construidas (`docker compose build api` si usas imagen local; `docker compose --profile herramientas build`) y flujos importados en Kestra (`MSYS_NO_PATHCONV=1 docker compose exec kestra sh /app/proyecto/importar_flows.sh`). Usuario admin de Kestra creado con los mismos valores del `.env`.
2. **Para la escena 1:** baja el stack (`docker compose down`, sin `-v`, para no perder volúmenes) y deja el comando listo. Levantar con volúmenes existentes tarda menos de un minuto. Si aun así tarda, graba y acelera ese tramo al doble.
3. **Para la escena 2:** la ingesta de un mes tarda (descarga del CSV, `dbt build` y Spark). No la esperes en vivo. Deja una ejecución ya terminada de `proyecto.produccion.ingesta` (periodo `2026-11`) y muéstrala en Executions (vista Gantt o Topology). Si quieres mostrar el disparo, abre el formulario de Execute, mira los inputs y ciérralo sin lanzar; o lánzala y corta el video a la ejecución terminada. Deja también abierta una consulta en Snowflake: `SELECT COUNT(*), MAX(fecha) FROM ECOBICI.OBT.OBT_ESTACION_VENTANA;` (noviembre aportó 1 964 160 filas, la OBT llega al 2026-11-30).
4. **Para la escena 5:** el tablero (http://localhost:8501) lee de `ECOBICI.PRODUCCION`. Verifica que carga y que L07 aparece con alertas. Plan B: consulta en Snowflake `SELECT * FROM ECOBICI.PRODUCCION.ALERTAS WHERE LOTE_ID = 'L07';`, o `docs/alertas.csv` abierto.
5. **Para la escena 6 (ver sección propia más abajo):** deja listo el champion en v1 y prueba el flujo completo una vez antes de grabar.
6. **Estado final del modelo:** antes de grabar, confirma con `curl http://localhost:8000/modelo` que el champion es la **v4**. Ese es el estado oficial de la entrega; al terminar la grabación debe quedar igual.
7. Ventanas abiertas y ordenadas: terminal (fuente grande), Kestra (8085), tablero (8501), MLflow (5000, opcional). No compartas pestañas con credenciales.

## Escenas

### 0. Presentación (0:00–0:15)

- **Pantalla:** diapositiva de título o el README.
- **Decir:** "Es el sistema que anticipa qué estaciones de Ecobici se quedan sin bicis en la próxima hora, para 10 camiones. Voy a mostrar el sistema funcionando de punta a punta."

### 1. Levantar la infraestructura (0:15–1:00)

- **Pantalla:** terminal.
  ```bash
  docker compose up -d
  docker compose ps
  ```
  Luego una pestaña con las URL: Kestra http://localhost:8085, MLflow http://localhost:5000, API http://localhost:8000/docs, tablero http://localhost:8501.
- **Decir:** "Un solo comando levanta Kestra, Spark, MLflow, la API y el tablero. Todos aparecen como arriba y la API ya sirve el modelo champion."
- **Verificación rápida en pantalla:** `curl http://localhost:8000/salud` debe decir `ok`.

### 2. Ingesta hasta la OBT: Kestra, dbt, Spark (1:00–2:15)

- **Pantalla:** Kestra, Executions, ejecución terminada del flujo `proyecto.produccion.ingesta` (periodo 2026-11). Abre el Gantt: `viajes_mensual`, luego `transformacion` (`dbt_build` y `spark_obt`). Muestra en los logs de dbt las pruebas en verde y el resumen de Spark. Cierra con la consulta de Snowflake a la OBT.
- **Decir:** "Entró un mes nuevo de viajes. Kestra lo carga, dbt construye Silver y Gold con sus pruebas, y Spark arma la OBT, una fila por estación y franja de 15 minutos. La OBT llegó hasta el 30 de noviembre, con 1,96 millones de filas nuevas. Esta ejecución ya estaba hecha porque tarda."

### 3. Predicción válida y entrada inválida (2:15–3:10)

- **Pantalla:** terminal. Primero la válida:
  ```bash
  curl -X POST http://localhost:8000/predecir -H "Content-Type: application/json" -d @api/ejemplo_peticion.json
  ```
  Señala `salidas_previstas_60m`, `decision`, `bicis_a_reponer`, `version_modelo` y `respaldo: false`. Después la misma petición sin `hora` (Git Bash; borra esa línea al vuelo y la manda por la entrada estándar):
  ```bash
  sed '/"hora"/d' api/ejemplo_peticion.json | curl -i -X POST http://localhost:8000/predecir -H "Content-Type: application/json" -d @-
  ```
  Señala el `422` (con `-i` se ve el código de estado) y `{"error":"entrada_invalida","campos":["hora"], ...}`.
- **Decir:** "Una fila válida devuelve la predicción, la decisión de reponer y cuántas bicis, con la versión del modelo. Si falta un campo, la API responde 422 y nombra el campo; nunca llega al modelo."

### 4. Rollback de versión (3:10–3:50)

- **Pantalla:** terminal.
  ```bash
  python scripts/demo_respaldo_rollback.py rollback --a 3
  ```
  Muestra los pasos que imprime: champion actual (v4), rollback a v3, recarga de la API, versión servida, y regreso a v4. Si quieres, `curl http://localhost:8000/modelo` antes y después.
- **Decir:** "Volver a una versión anterior es mover un alias, sin reconstruir ni reiniciar. La API lo toma al instante, y el script deja todo como estaba."
- Si algo falla: el token se lee de `ADMIN_TOKEN` (entorno o `.env`); el script no lo imprime.

### 5. Lote con deriva dispara una alerta (3:50–4:45)

- **Pantalla:** tablero http://localhost:8501, vista lote por lote en L07 (costo y PSI). Muestra el salto del PSI de `salidas` y las alertas. Plan B: tabla `ALERTAS`, filas de L07.
- **Decir:** "Desde el 19 de noviembre simulamos 50 % más de demanda. En el lote L07 las entradas de salidas se disparan (PSI mayor que 1 contra un umbral de 0,25) y el sistema alerta al equipo de datos. Las llegadas, que no alteramos, quedan en verde. Una alerta de datos sola no reentrena: el costo tiene que superar 2,90 en dos lotes seguidos, y eso ocurre en L08."
- **Datos para señalar:** `docs/alertas.csv` (L07: `psi_alto` en salidas, salidas_lag_15m, salidas_ultima_hora; L08: `costo_sobre_umbral`, `dispara_reentrenamiento = True`).

### 6. Reentrenamiento con pausa de aprobación y cambio de modelo (4:45–6:15)

- **Pantalla:** Kestra, Executions, ejecución de `proyecto.produccion.reentrenamiento` en estado PAUSED (ver "Cómo repetir la pausa" abajo). Muestra el log con "Challenger vN vs champion vM ... La regla RECOMIENDA promover. Esperando aprobación humana." Pulsa **Resume**, marca `aprobar = true`, escribe un comentario ("Apruebo: baja el costo 3:1 en el lote de evaluación"), confirma. Termina con:
  ```bash
  curl http://localhost:8000/modelo
  ```
  y muestra la versión nueva (el alias cambió sin reconstruir la imagen; la API lo toma sola en 30 s o al instante con `POST /recargar`).
- **Decir:** "Cuando el costo pasó el umbral dos lotes seguidos, Kestra entrenó un challenger continuando el modelo con la ventana de 28 días. La regla de promoción pide bajar el costo más de una desviación de la validación. Si la cumple, el flujo se detiene: una persona decide. Aquí aprobamos y la API sirve el modelo nuevo. El modelo nunca se promueve solo."

#### Cómo repetir la pausa de aprobación para grabarla

La ejecución original (disparada por la alerta de L08) ya terminó. Para grabar la pausa hay que relanzar `reentrenamiento` a mano, con los inputs de ese disparo (ver `kestra/reentrenamiento.yml`: `motivo`, `lote_fin`, `lote_eval`, `lote_disparo`). Con el champion actual (v4), el challenger no necesariamente supera la regla, y si no la supera el flujo se rechaza solo y **no hay pausa**. Para que la pausa sea reproducible:

1. **Antes de grabar**, deja el champion en v1 (el estado del disparo original):
   ```bash
   MLFLOW_TRACKING_URI=http://localhost:5000 python -m src.reentrenar rollback --version 1
   curl http://localhost:8000/modelo   # debe decir version 1 (espera 30 s o POST /recargar)
   ```
2. En Kestra: Flows, `proyecto.produccion.reentrenamiento`, Execute con:
   - `motivo`: `demo video: costo_sobre_umbral en L08`
   - `lote_fin`: `L07`
   - `lote_eval`: `L08`
   - `lote_disparo`: `L08`

   Son los mismos lotes del disparo real (entrena hasta L07, evalúa en L08; v1 baja de 4,241 a unos 4,11), así que la regla recomienda promover y el flujo queda PAUSED. El paso de entrenar toma unos 6 minutos en Kestra (3 de entrenamiento más la carga de datos): graba la pausa y corta o acelera la espera.
3. En el video: Resume, `aprobar = true`, comentario, y `curl http://localhost:8000/modelo` mostrando el cambio de v1 a la versión nueva (v5).
4. **Después de grabar**, restaura el estado oficial:
   ```bash
   MLFLOW_TRACKING_URI=http://localhost:5000 python -m src.reentrenar rollback --version 4
   curl http://localhost:8000/modelo   # debe decir version 4
   ```

**Advertencias.**
- Cada relanzamiento **registra una versión nueva en MLflow** (v5, y más si repites o ensayas) y una fila en la tabla `REENTRENAMIENTOS` de Snowflake. Aunque rechaces, la versión queda registrada en MLflow. No borres nada.
- **No vuelvas a correr `scripts/produccion/exportar_evidencia.py`** después: los CSV de `docs/` quedarían con corridas y reentrenamientos de la demo mezclados con los de la simulación.
- Si prefieres no tocar el champion: lanza con los mismos inputs y en Resume pon `aprobar = false` (el flujo ejecuta `rechazar`, el champion queda intacto). Se muestra la pausa y el rechazo, pero no el cambio de modelo que pide el enunciado; por eso recomendamos aprobar y luego `rollback --version 4`.
- Si el champion ya fue devuelto a v4 y la regla no recomienda promover, el flujo termina con el log "rechazado por la regla": repite el paso 1.
- Esta receta no se ejecutó al preparar el guion; ensáyala una vez antes de grabar.

### 7. Interruptor de respaldo (6:15–6:40)

- **Pantalla:** terminal.
  ```bash
  python scripts/demo_respaldo_rollback.py respaldo
  ```
  Señala: respuesta normal (modelo), el intento sin token que se rechaza, interruptor ON con `respaldo: true` y `/salud` en `degradado`, y interruptor OFF.
- **Decir:** "Si el modelo se retira, un interruptor lo reemplaza por la regla de referencia, el perfil estacional. Sin token se rechaza. Todas las respuestas indican que están en respaldo."

### 8. Cierre (6:40–6:55)

- **Pantalla:** diapositiva de recomendación o `docs/criterio_retirada.md`.
- **Decir:** "El sistema detecta, reentrena con una persona que aprueba, y se puede frenar. Recomendamos ajustar y hacer un piloto con el despachador. Gracias."

## Lista de comprobación del enunciado

- [x] Levantar la infraestructura con docker compose (escena 1)
- [x] Ingesta hasta la OBT: Kestra, dbt y Spark (escena 2)
- [x] Predicción válida y entrada inválida rechazada (escena 3)
- [x] Rollback de versión (escena 4)
- [x] Lote con deriva dispara una alerta (escena 5)
- [x] Reentrenamiento con pausa de aprobación y cambio de modelo (escena 6)
- [x] Interruptor de respaldo (escena 7)
- [ ] Pegar el enlace del video en el documento técnico (lo hace quien edita el memo)

## Consejos de grabación

- Resolución 1080p, fuente de terminal grande (18 pt o más), zoom del navegador al 125 %.
- Prepara cada comando en un archivo de apuntes para pegarlo y no teclear en vivo.
- Corta las esperas largas (entrenamiento, `docker compose up`); no hace falta mostrarlas completas.
- Verifica que ningún token, contraseña ni el `.env` aparezcan en pantalla.
