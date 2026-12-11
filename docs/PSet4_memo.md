<div class="portada" markdown="1">

# PSet #4: Despliegue, monitoreo y comunicación del modelo
## Documento técnico del proyecto Ecobici CDMX (PSets #1 a #4)

**Integrantes:** Anthony Aguiar, Diego Changotasig, Marcos López, Daniel Martínez, Diego Parra. Fundamentos de Ciencia de Datos, USFQ. 9 de diciembre de 2026.
**Repositorio:** <https://github.com/Dmt-155lbs/proyecto_final> (público; imagen de la API en `ghcr.io/dmt-155lbs/proyecto-final-api`).

<p class="video">ENLACE DEL VIDEO: (pendiente)</p>

**Resumen.** El despachador de Ecobici recibe cada 15 minutos la lista de estaciones que se quedarían sin bicicletas en la hora siguiente, con cuántas reponer. En la simulación de noviembre de 2026 (10 lotes de 3 días, 1.964.160 predicciones, 682 estaciones) el modelo bajó el costo asimétrico 3:1 un 20,5 % frente a la regla actual (perfil estacional) en los seis lotes estables y un 27,5 % en los cuatro con deriva inducida, y dejó 44 % menos bicicletas sin anticipar en el total de los 10 lotes (1,22 M frente a 2,17 M). No mejora la selección de las estaciones más urgentes: el recall@10 queda igual o ligeramente por debajo de la línea base (0,58 frente a 0,59). La deriva inducida disparó dos reentrenamientos por continuación del champion, ambos promovidos por una persona (v1 a v3, v3 a v4).

</div>

## 1. Problema y formulación

La formulación final difiere de la propuesta del PSet #1 en varios puntos; cada cambio y su motivo están en `docs/cambios.md` (anexo).

| Elemento | Versión final |
|---|---|
| Problema | El rebalanceo es reactivo: la camioneta llega cuando la estación ya está vacía o llena. Se anticipa qué estaciones se vaciarán para despachar los 10 camiones del turno con mejor orden, sin más flota. |
| Unidad | Cicloestación × día × franja de 15 min (682 estaciones, 96 franjas por día, 65.472 predicciones diarias). |
| Target y horizonte | `y_salidas_prox_60m`: salidas en los 60 min siguientes, emitido al cierre de cada franja. Regresión de conteo. (PSet #1: salidas y llegadas a 30 y 60 min.) |
| Métrica técnica | MAE (la mediana es robusta al target sesgado: 35,8 % de ceros, cola hasta 295). |
| Métrica de negocio | Costo asimétrico 3:1 por estación-hora, media de 3·(y−ŷ)⁺ + (ŷ−y)⁺: una salida no anticipada es un usuario sin bici; sobreestimar cuesta un viaje de camión de más. Se acompaña de bicicletas no anticipadas y recall@10 de estaciones que entran en estado crítico. El peso 3:1 se fijó antes de ver resultados (con sensibilidad 2:1 y 5:1). |
| Línea base | Perfil estacional: promedio suavizado por estación × día de la semana × franja. Es lo que haría un operador con el histórico y es además el respaldo de la API. |
| Umbral de decisión | Reponer si el inventario proyectado (`bicis_disponibles − salidas_previstas_60m`) queda bajo el 10 % de la capacidad; cantidad = bicis que faltan para llegar al 10 %. El despachador atiende las k = 10 estaciones más urgentes de cada hora. Solo se usa el lado bajo: el modelo registrado predice salidas, y el lado de saturación pediría un modelo de llegadas. |
| Juicio humano | El despachador puede sobrescribir la lista (obras, eventos). Se añadió una segunda intervención: una persona aprueba cada cambio de modelo (sección 6). |

## 2. Arquitectura end-to-end

![Arquitectura del proyecto, de la fuente al reentrenamiento](arquitectura.png){width=100%}

**Flujo.** Kestra ingiere los CSV mensuales de viajes y el feed GBFS a Bronze en Snowflake; dbt produce Silver y Gold con sus pruebas; Spark construye la OBT desde Gold. Con la OBT se experimenta y se registra el modelo en MLflow (`ecobici-modelo`). La API, en un contenedor, carga `models:/ecobici-modelo@champion`. El flujo `produccion_lotes.yml` puntúa cada lote llamando a la API, que registra cada predicción en `PRODUCCION.PREDICCIONES`; a continuación `monitoreo.yml` calcula las métricas del lote y, con el target del lote anterior, su desempeño; las alertas quedan en `ALERTAS` y se ven en el tablero. Si se cumple la regla de desempeño, `reentrenamiento.yml` entrena un challenger, lo compara con el champion y se detiene hasta que una persona decida. Tres decisiones estructurales:

- **El código se despliega solo; el modelo no.** CI/CD publica la imagen de la API con el hash del commit; el modelo cambia moviendo un alias en el registro (sección 6).
- **Un servicio, dos usos.** La API existe aunque el patrón sea batch: es el punto único de puntuación y de registro, de modo que lo que se audita es lo que se sirvió.
- **Compuerta de calidad antes de la OBT.** `dbt build` falla si un test falla y Spark no corre; Spark además aborta sin escribir si los joins no cuadran (sección 3).

## 3. Datos

**Ingesta.** Dos fuentes con cadencias distintas: viajes (un CSV mensual con un mes de retraso, ~1,6 M filas) y GBFS (inventario sobrescrito cada 10 s, capturado cada 2 min). Los nombres de archivo siguen ocho patrones distintos entre 2010 y 2026, así que un script resuelve la URL real desde el índice del portal (199 archivos). La captura de GBFS no despierta el warehouse (`PUT` a un stage; un `COPY INTO` por hora): 24 reanudaciones diarias en lugar de 720, ~12 créditos/día que habrían agotado el trial en dos semanas. *Retries* según la falla esperable: constantes (3 × 10 s) para el feed, exponenciales (4 intentos, 30 s a 10 min) para la descarga de 95 MB; un error de código falla igual en cada intento, por eso las transformaciones reintentan una sola vez. *Backfill*: el período sale de `trigger.date`, no de la fecha de hoy; se verificó recargando el período 2026-07 (1.493.484 filas, las mismas que había). Cada carga borra su período antes del `COPY`, así que repetirla N veces deja el mismo resultado.

**Calidad** (20.264.648 viajes; evidencia en `docs/calidad_de_datos.md`). Principio: un viaje se elimina solo si el evento no pudo ocurrir o está contado dos veces; si es real y un atributo está mal, se corrige el atributo.

| Problema | Métrica | Decisión |
|---|---|---|
| Duplicados exactos o lógicos | 0 | Test permanente (`bici_id + retiro_ts` único) |
| Género `?` | 610.494 (3,01 %); varía con fin de semana (3,51 % vs 2,89 %) y edad: MAR | `NULL`; se conserva el viaje, para no sesgar hacia commuters |
| Edad en decimal | 29,4 %; cambio de formato del publicador en jun-2026 | Cast explícito `TRY_TO_NUMBER`; Bronze guarda todo como texto |
| Falsos arranques (< 1 min) y reingresos de bici | 2.449 y 167 | Eliminar: 2.616 filas (0,013 %); Silver = 20.262.032 |
| Edad fuera de 16–90 | 281 | `NULL`, sin imputar con la media |
| Viaje > 24 h; estación fuera del catálogo | 659; 842 retiros | Conservar y marcar |
| GBFS en UTC, viajes en hora local | todo el feed | `CONVERT_TIMEZONE` (evita 6 h de desfase) |

**Capas y modelo dimensional.** Bronze conserva el dato crudo (`VARCHAR`/`VARIANT`); Silver (`stg_*` sin lógica de negocio, `int_*` con diagnóstico y limpieza separados) y Gold (star schema) con `ref()` entre modelos. El hecho central es `fct_flujo_estacion`, de **grano estación × día × franja de 15 min**, denso (incluye las franjas con cero salidas, porque el modelo debe ver los ceros y porque solo en una grilla densa un rezago de una fila equivale a 15 min). Comparte `dim_estacion`, `dim_fecha` y `dim_franja` con `fct_viajes` (un viaje) y `fct_disponibilidad` (una estación por snapshot GBFS). `dbt build` termina con 70 pruebas en PASS y 1 advertencia (capacidad en vivo distinta del catálogo en 7 estaciones, ±1 anclaje). Las reglas de negocio también son pruebas: conservación de viajes al agregar a franjas, `arribo ≥ retiro` y `flujo_neto = llegadas − salidas`.

![Modelo dimensional de Gold](modelo_dimensional.png){width=60%}

**OBT** (Spark): mismo grano que el hecho central; agrega las tres dimensiones, la disponibilidad resumida a la franja, rezagos (15 min, última hora, mismo momento ayer y semana pasada) y los objetivos a 30 y 60 min. Validación de joins: antes, cada dimensión tiene tantas llaves distintas como filas y la disponibilidad (~7 snapshots por franja) se resume a una fila por estación-franja, porque unir el detalle multiplicaría cada fila por ~7; después, filas de la OBT = filas del hecho (25.861.440 hasta sep-2026), grano único, suma de salidas idéntica (20.261.932) y cero filas sin dimensión. Si algo falla, el job aborta sin escribir. Noviembre se cargó con el mismo pipeline (+1.964.160 = 682 × 96 × 30 filas).

**Batch frente a streaming.** El pipeline es batch (micro-batch sobre una fuente de polling): predecir cada 15 min es *batch prediction*, GBFS es una vista materializada que se sobrescribe, una camioneta tarda 20–30 min en llegar y los viajes se publican una vez al mes. Se justificaría streaming si hubiera un consumidor a demanda (una app que reserva bicis), alertas en segundos o un stream real de eventos; aun así se migraría solo esa pieza.

## 4. Modelado

**Hallazgos de la EDA que cambiaron el experimento.** (1) Target de conteo sesgado (35,8 % de ceros, asimetría 3,75): MAE y Spearman en lugar de RMSE y Pearson. (2) Los atípicos (Z ≥ 3: 1,8 %, 78 % en tarde y mañana) son demanda pico real: no se eliminan. (3) El 10 % de las estaciones genera el 23,9 % de las salidas y el perfil histórico estación × día × hora tiene Spearman 0,82 con el target: la línea base es exigente (MAE 1,53 frente a 2,97 de predecir cero) y la identidad de la estación entra como feature. (4) El 42,8 % de las franjas tiene la estación vacía en algún momento: las salidas observadas subestiman la demanda (censura). (5) El GBFS solo cubre 6 días con viajes (26–31 oct): el inventario queda fuera de las features y se usa solo para la métrica operativa.

**Features y no-fuga.** 25 entradas (14 numéricas, 5 binarias, 2 categóricas, 4 derivadas) que existen al cierre de la franja *t*; los rezagos usan `rowsBetween(-k,-1)` y el target suma *t+1…t+4*. El `perfil_estacional` se ajusta *dentro* del Pipeline solo con el train de cada pliegue; la ablación mostró su aporte (CV MAE 1,424 con ella, 1,519 sin ella). Plan de prueba de no-fuga: (a) recalcular desde la serie cruda de viajes `salidas_ultima_hora`, `salidas_lag_15m` y el target y compararlos con la OBT (las tres pruebas dieron `True`); (b) pliegues sin días compartidos y con 1 día de hueco; (c) cuantificar la fuga evitada: calcular el perfil con todo el dataset volvía la CV entre 3,7 % y 5,5 % más optimista.

**Validación.** Una sola división: entrenamiento 1-sep-2025 a 29-sep-2026 (25,8 M filas; el 30-sep se purga porque su target mira al 1-oct) y test = octubre 2026 (2,03 M filas), usado una vez. CV `TimeSeriesSplit` sobre días, 3 pliegues (dic–mar, mar–jun, jun–sep) con hueco de 1 día: una partición aleatoria pondría en entrenamiento franjas posteriores a las de validación, y como los rezagos de una fila son parte del target de otra, el modelo vería las respuestas.

**Líneas base y candidatos** (CV de 3 pliegues, 100 % del train):

| Modelo | CV MAE | Costo 3:1 CV |
|---|---|---|
| Dummy (mediana) | 2,775 ± 0,093 | 6,614 ± 0,321 |
| Perfil estacional (negocio) | 1,533 ± 0,021 | 2,893 ± 0,165 |
| Perfil ajustado al costo | 1,891 ± 0,083 | 2,637 ± 0,045 |
| Ridge / LightGBM / MLP / Random Forest | 1,495 / **1,424** / 1,433 / 1,439 | 2,854 / 2,710 / 2,716 / 2,692 |
| Chronos-Bolt (zero-shot, 200 mil filas) | 1,591 ± 0,058 | 4,121 ± 0,154 |

Hallazgo: en MAE los cuatro modelos entrenados superan a ambas líneas base, pero en costo 3:1 ninguno supera al perfil ajustado al costo (2,637): con pérdida simétrica predicen la mediana y se quedan cortos. Un LLM por prompting (60 filas) obtuvo MAE 2,23 frente a 2,05 del perfil y no es viable a 682 estaciones cada 15 min.

**Tuning** (Optuna TPE, 30 configuraciones por modelo, optimizando el costo de CV): LightGBM mejora de 2,710 a **2,389 ± 0,049** (mejora 0,321, mayor que la desviación entre pliegues); el Random Forest (2,692 a 2,651) y el MLP (2,716 a 2,680) no mejoran más que el ruido. El mejor LightGBM usa la **pérdida cuantil 0,75** (= 3/(3+1)), que sube el MAE pero baja el costo un 12 %. El RF ajustado pesa ~20 GB y no es registrable.

**Modelo ganador.** Regla fijada antes del test: menor costo de CV entre modelos registrables, confirmado solo si no pierde recall@10 frente a la línea base. **Champion: LightGBM cuantil 0,75, `ecobici-modelo` versión 1, run `c9d52966980d491491e389ef3b7cf5fa`**; challenger: MLP (versión 2, run `fab306393c3d4e82ae9f765463310915`), 0,291 peor en CV, más que la mayor desviación entre pliegues (0,144). Test de octubre:

| Test oct-2026 | MAE | Costo 3:1 | Bicis no anticipadas | recall@10 [IC 95 %] |
|---|---|---|---|---|
| **Champion LightGBM q0,75** | 1,703 | **2,419** | **727 mil** | 0,699 [0,644; 0,749] |
| Challenger MLP | 1,411 | 2,823 | 1,43 M | 0,716 [0,649; 0,774] |
| Perfil estacional (negocio) | 1,560 | 3,139 | 1,60 M | 0,711 [0,649; 0,770] |

Frente a lo que se hace hoy, el costo baja 23 % y quedan 55 % menos bicis sin anticipar; el recall@10 empata con las líneas base (los IC se traslapan). Sobreestima a propósito (MAE 1,70 frente a 1,56): algún viaje de camión de más. Al cargar `models:/ecobici-modelo@champion` en limpio se reproducen el MAE (1,702600) y el costo (2,419317) del test.

## 5. Despliegue

**Patrón: batch cada 15 minutos.** La decisión es un ranking de las 682 estaciones (el top-k compara todas entre sí; no puede puntuarse una sola), la camioneta tarda 20–30 min, los datos se agregan por franja de 15 min y el volumen son 65.472 predicciones por día, todas a la vez. Una predicción con más de una franja de antigüedad ya perdió 25 % de su ventana de 60 min, lo que descarta un lote diario pero no exige milisegundos. Latencias medidas (laptop, `uvicorn` de 1 worker): `POST /predecir` p50 21 ms (p95 28 ms); `POST /predecir_lote` con 682 filas (toda la red) 132 ms; con 5.456 filas (8 franjas) 533 ms. Puntuar la red cuesta ~0,13 s de los 900 s de una franja. **Qué tendría que cambiar para que online fuera el adecuado:** que la acción dejara de ser un ranking de toda la red (p. ej. una app que le pregunta al usuario "¿habrá bici en esta estación cuando llegue?", con latencia < 300 ms) o que los datos llegaran como eventos.

**Servicio.** FastAPI en Docker con `GET /salud`, `GET /modelo`, `POST /predecir`, `POST /predecir_lote` (hasta 20.000 filas, lo usa Kestra), `GET /metricas`, `POST /respaldo` y `POST /recargar` (estos dos con `X-Token`). El modelo se carga de `models:/ecobici-modelo@champion` y un hilo revisa el alias cada 30 s: cambiar de versión no reconstruye la imagen. El esquema Pydantic replica la firma de MLflow (24 columnas) con tipos, rangos derivados del histórico y categorías permitidas, y prohíbe campos extra. Cada predicción se registra de forma asíncrona con id, timestamp, entradas, salida, decisión, versión, alias, `run_id`, respaldo y latencia. Ejemplo real (`api/ejemplo_peticion.json`, estación 001, 18-nov, 08:00):

```
POST /predecir   {"estacion_codigo":"001","franja_key":32,"fecha":"2026-11-18","hora":8,"salidas":3,...,"bicis_disponibles":6}
200  {"salidas_previstas_60m":24.0489,"decision":"reponer","bicis_a_reponer":22,
      "inventario_proyectado":-18.049,"version_modelo":"4","respaldo":false}
422  (sin el campo "hora")  {"error":"entrada_invalida","campos":["hora"],...}
```

**Pruebas (68, `tests/`).** *Contrato:* entrada válida da 200 con el esquema; campo faltante, tipo incorrecto, categoría desconocida, valor fuera de rango, hora incoherente con la franja y campo extra dan 422 con el campo que falló. *Modelo:* el modelo de `tests/fixtures/modelo` (guardado con `mlflow.sklearn.save_model`) reproduce el MAE y el costo registrados sobre una muestra fija de 20.000 filas de octubre; la tolerancia es 3 errores estándar bootstrap, porque la métrica registrada es de 2,03 M filas y la diferencia esperada es error de muestreo (falla por azar < 0,3 % de las veces, mientras que un modelo distinto se sale de la banda). *Comportamiento:* más actividad reciente no reduce la demanda prevista; la hora pico laboral supera a la madrugada; menos bicicletas disponibles nunca reduce la reposición; la estación vacía se repone y la llena no. *Respaldo:* si el modelo no carga, el servicio responde con el perfil estacional e indica `respaldo: true`; el interruptor por endpoint exige token. Además hay pruebas de alertas, deriva, lotes y pipeline. `ci.yml` corre en cada push y pull request: instala dependencias, construye la imagen, ejecuta pytest y hace una prueba de humo del contenedor; `cd.yml` publica la imagen con el hash del commit y `:latest` cuando CI pasa en `main`.

**Qué queda fuera de CI.** No hay MLflow ni Snowflake en CI: no se prueban la conexión a Snowflake, la escritura asíncrona de `PREDICCIONES` (en CI el registro va en memoria), la carga por alias contra el registry real, los flujos de Kestra, dbt ni Spark, ni la latencia bajo carga. Esos puntos se verificaron a mano en la simulación (secciones 6 y 7) y ninguna prueba automática los protege.

![GitHub Actions: CI y CD en verde](img_pset4/github_actions.png){width=47%} ![Paquete publicado en GHCR](img_pset4/github_paquete.png){width=47%}

## 6. Versionado, reentrenamiento y despliegue continuo

**Regla de promoción.** Un challenger reemplaza al champion si, evaluados ambos en el mismo lote etiquetado más reciente (que ninguno vio al entrenar), la **reducción del costo 3:1 supera la desviación estándar de la CV (0,049)** del champion. Si no la cumple, se rechaza sin pausa y el champion queda intacto. Si la cumple, el flujo se detiene en una tarea `Pause` de Kestra hasta que una persona apruebe o rechace; aprobar mueve el alias `champion` y deja el anterior en `anterior`.

**Disparador.** Por desempeño: costo 3:1 del lote sobre **2,898** durante **2 lotes seguidos**. El umbral es la media + 2 sd del costo de los 10 lotes de 3 días de octubre con el champion (`monitoreo/calibracion_lotes_octubre.csv`; media 2,428, sd 0,235), no la sd de la CV: con 0,049 el umbral sería ~2,49 y alarmaría con lotes normales, porque la variación entre lotes de 3 días es ~5 veces la de pliegues de ~100 días. La cuenta de lotes seguidos **se reinicia tras cada reentrenamiento**, para no disparar uno segundo por el mismo episodio antes de ver al modelo nuevo; por eso no hay alerta de costo en L09. Hay además un disparo por calendario (día 1 de cada mes). La deriva de datos sin caída del costo no reentrena.

**Ventana y estrategia.** Se eligió simulando sobre octubre (deriva ×1,5 desde el 19-oct, entrenamiento hasta el 21-oct, evaluación 22–24 oct; `docs/simulacion_reentrenamiento_octubre.csv`):

| Estrategia (octubre, con deriva) | Costo 3:1 |
|---|---|
| Champion sin reentrenar | 5,410 |
| Desde cero, ventana de 7 / 14 / 28 / 56 días | 7,580 / 6,767 / 6,008 / 5,709 |
| **Continuación**, ventana 14 / **28** / 56 días | 5,206 / **5,039** / 5,100 |
| Control sin deriva: sin reentrenar, continuación 28 d | 2,621, 2,591 |

Reentrenar desde cero pierde frente al champion: le faltan los 13 meses de historia. Se adoptó la **continuación**: el champion más 300 árboles nuevos (tasa 0,05) con la misma preparación de `src/pipeline.py` y sus hiperparámetros, sin repetir el tuning, sobre una ventana móvil de 28 días con **peso 5 a los días de producción** (4 ciclos semanales completos; con 56 días los días recientes se diluyen). El control muestra que continuar no daña al modelo cuando no hay deriva. La corrida queda en MLflow con `fase=reentrenamiento` y el motivo, y la versión nueva entra al registro con el alias `challenger`.

**Ciclo completo sobre la deriva.**

| | Disparo | Challenger | Evaluado en | Costo champion → challenger | Decisión |
|---|---|---|---|---|---|
| 1 | L08: costo 4,240 > 2,898 en L07 y L08 | v3, run `f0506fd1…` | L08 | 4,241 → 4,109 (−0,13 > 0,049) | Promovido por una persona; sirvió L10 |
| 2 | L10: costo 3,376 > 2,898 en L09 y L10 | v4, run `3ff9f8e7…` | L10 | 3,376 → 3,055 (−0,32 > 0,049) | Promovido al cierre; v3 queda como `anterior` |

Cada continuación tomó ~3 min de cómputo (169 s y 188 s). El MAE de v4 es algo peor (1,899 frente a 1,821 de v3): el cuantil 0,75 sacrifica error absoluto por no quedarse corto, y la decisión se toma por costo. El contrafactual evalúa cada versión sobre los mismos lotes (`docs/contrafactual_modelos.csv`); solo cuentan los lotes que la versión no vio al entrenar:

| Costo 3:1 | L08 | L09 | L10 |
|---|---|---|---|
| v1 | 4,241 | 4,308 | 3,398 |
| v3 | 4,109 | 4,000 | 3,376 |
| v4 | (visto) | (visto) | 3,055 |

v3 mejora a v1 en L08 y L09 (L09 no se usó para decidir) y apenas la iguala en L10, porque la deriva de `salidas_mismo_momento_semana_pasada` empezó el 26-nov, cuando v3 ya estaba entrenada; v4 mejora a v3 en L10. v4 no se ha probado en lotes posteriores.

**Rollback y respaldo, evidenciados.** `scripts/verificar_respaldo_rollback.py` envió la misma fila (estación 001, 18-nov) con el champion v4, luego con el alias movido a v1 (la API recargó sin reconstruir la imagen y `/modelo` reflejó el cambio) y de vuelta a v4: v4 predijo 24,05 (22 bicis a reponer) y v1, 22,83 (21). Las seis filas de las dos demostraciones (rollback y respaldo) quedaron en `PREDICCIONES` con su versión.

**Por qué el modelo no se promueve automáticamente.** Un cambio de código se valida con pruebas deterministas y se puede revertir en minutos. Un modelo nuevo cambia a qué estaciones van los camiones; su calidad solo se valida con datos recientes y un criterio de negocio, y la mejora medida en un lote de 3 días puede ser ruido o el efecto de un feriado. Alguien debe responder por el cambio. En la práctica la persona aportó contexto que la regla no tiene: al aprobar v4 anotó que v3 no capturó la deriva de la semana pasada desde el 26-nov.

**Trazabilidad.** Ejemplo: la fila de `docs/trazabilidad_ejemplo.csv` (muestra con todas las columnas de `PREDICCIONES`; la tabla completa está en Snowflake) con `id_prediccion = 6a089b9531e84241a5ce186d2fe752b4` (estación 001, 29-nov, franja 34, lote L10, predicción 9,05, decisión `reponer`, 4 bicis, latencia 360 ms) tiene `modelo_version = 3`, alias `champion` y `run_id = f0506fd1b8004e789d5f77b7c1f91b74`. Ese run (`docs/reentrenamientos.csv`) registra `datos_tabla_origen = ECOBICI.OBT.OBT_ESTACION_VENTANA + ECOBICI.PRODUCCION.LOTES_*`, ventana 2026-10-25 a 2026-11-21, 1.830.488 filas (1.372.184 de producción) y `datos_hash = d4bac25e954ec0a6`, y su tag `champion_previo_run_id` apunta a `c9d52966…` (v1: tabla `ECOBICI.OBT.OBT_ESTACION_VENTANA`, 2025-09-01 a 2026-09-29, 25.795.968 filas, hash `7711a0bef7a1cc37`, OBT construida el 2026-11-22 07:42). La OBT sale de `spark/jobs/construir_obt.py`, que lee `GOLD.FCT_FLUJO_ESTACION`, `DIM_ESTACION`, `DIM_FECHA`, `DIM_FRANJA` y `FCT_DISPONIBILIDAD`, producidas por dbt (`dbt/models/marts`) desde Silver (`int_viajes`, `int_disponibilidad`) y esta desde Bronze. El `datos_hash` (estación, fecha, franja y target) permite comprobar el conjunto exacto, pero no hay una copia inmutable de la OBT: es una limitación (sección 10).

## 7. Simulación, monitoreo y alertas

**Construcción de los lotes.** Los datos posteriores al corte son noviembre de 2026 (viajes publicados el 3-dic y GBFS de todo el mes), cargados por el pipeline del PSet #2 a la misma OBT. Se cortaron en **10 lotes de 3 días** (L01 = 1–3 nov … L10 = 28–30 nov, ~196.416 predicciones cada uno), que mezclan días laborales y fines de semana. El target de una fila solo existe una hora después, así que el sistema itera: la iteración *k* predice el lote *k* y evalúa el *k−1*; un reentrenamiento disparado en *k* entrena hasta *k−2* (sin las franjas cuyo objetivo cae después del corte) y evalúa en *k−1*.

**Deriva inducida (L07 a L10, desde el 19-nov).** Escenario supuesto, no medido: una contingencia de movilidad sube 50 % la demanda en toda la red. Cada valor *x* de `salidas`, `salidas_lag_15m`, `salidas_ultima_hora` y del target `y_salidas_prox_60m` pasa a ⌊1,5 *x* + 0,5⌋ desde el 19-nov; `salidas_mismo_momento_ayer` desde el 20-nov y `salidas_mismo_momento_semana_pasada` desde el 26-nov, porque un rezago respeta el calendario. No se alteran las llegadas, el calendario, las estaciones ni el inventario: las llegadas son el control negativo. Cambian la distribución de las features y el nivel del objetivo.

**Umbrales y alertas.** PSI por feature contra el train (`monitoreo/referencia.parquet`): 0,10 advertencia y 0,25 alerta (convencionales). KS (numéricas) y χ² (categóricas) respaldan, pero con ~196 mil filas el KS rechaza (p < 0,01) en 14 de las 19 variables en los 10 lotes, incluidos L01 a L06; por eso decide el PSI. Solo las features de flujo disparan alertas: el PSI de calendario sube por el recorte de 3 días del lote (p. ej. `es_fin_de_semana` 2,35 en L02), no por deriva. χ² no cambió (p = 0,87 y 0,36 en todos los lotes). Datos: máximo de faltantes 0,73 % (latitud, longitud y capacidad de estaciones temporales), 0 % fuera de rango y 0 estaciones no vistas.

| Alerta | Umbral | Ventana | Severidad | Recibe | Acción | Disparos |
|---|---|---|---|---|---|---|
| PSI de feature de flujo o de la predicción | > 0,25 | 1 lote | Alta | Equipo de datos | Revisar la fuente; sola no reentrena | L07: 3; L08: 4; L09: 4; L10: 5 |
| PSI (advertencia) | 0,10 a 0,25 | 1 lote | Baja | Equipo de datos | Registrar; revisar si se repite 3 lotes | L07, L09 (1 c/u) |
| Costo 3:1 del lote | > 2,898 | 2 lotes seguidos | Alta | Equipo de modelo | Disparar `reentrenamiento.yml` | L08, L10 |
| MAE del lote | > 1,809 (CV: 1,757 + 2 × 0,026) | 1 lote | Media | Equipo de modelo | Advertencia de deriva conceptual | L04, L07 a L10 |
| Costo del modelo contra línea base | modelo ≥ base | 2 lotes seguidos | Crítica | Responsable de operación | Activar respaldo | Ninguno |
| Faltantes > 5 %, estaciones no vistas > 1 %, latencia p95 > 2.000 ms por 1.000 filas, 5xx > 1 %, disponibilidad < 99 % | `umbrales.json` | 1 lote | Alta / Media | Datos, modelo, plataforma | Revisar fuente o servicio | Ninguno |

**Falsa alarma.** L04 disparó `mae_sobre_cv` (MAE 1,89 frente a 1,809) sin que el modelo cambiara y con costo 2,63, bajo el umbral. Es el comportamiento esperado: un lote de 3 días que incluye fin de semana fluctúa más que un pliegue de ~100 días (3 de los 10 lotes de octubre superan 1,809 sin cambio alguno). Por eso el MAE de la CV quedó como advertencia que no reentrena y la alerta que reentrena usa el costo con un umbral calibrado con lotes del mismo tamaño. En L01 a L06 no hubo ninguna otra alerta (PSI ni costo): cero falsas alarmas que reentrenen.

![Monitoreo lote por lote: sistema, modelo, desempeño y deriva (la banda marca la deriva inducida)](img_pset4/monitoreo_lotes.png){width=100%}

**Lectura de las gráficas.** *Sistema:* 39 solicitudes por lote, 0 % de errores 4xx y 5xx y disponibilidad 100 %; latencia p50 de 247 a 400 ms por solicitud de ~5.456 filas y p95 de 348 a 527 ms, con un pico de 826 ms en L10 (151 ms por 1.000 filas, bajo el umbral de 2.000). *Modelo:* recomienda reponer en 62–79 % de las filas (muchas estaciones están por debajo del 10 % de capacidad), así que la acción útil depende del top-k de 10 camiones por hora, no de la decisión por fila. *Predicción:* su PSI nunca pasa de 0,04: el modelo no sigue la deriva, que es justo lo que muestra el costo.

**Diagnóstico del tipo de deriva.** Se combinan dos señales: si las entradas cambian (PSI de flujo > 0,25) y si el desempeño cae (costo > umbral).

| Entradas | Desempeño | Diagnóstico | Acción en el proyecto |
|---|---|---|---|
| Cambian | Se mantiene | Deriva de datos sin impacto | Alerta PSI al equipo de datos; registrar; no reentrenar. No ocurrió en la simulación. |
| Cambian | Cae | Deriva de datos con impacto | Reentrenar con ventana reciente, con aprobación humana. **L07 a L10 (costo 4,55; 4,24; 4,31; 3,38 contra 2,90).** |
| Estables | Cae | Deriva conceptual | No reentrenar a ciegas: revisar etiquetas, definición del target y cambios del negocio; evaluar respaldo. No ocurrió. |

El diagnóstico automático marcó "deriva de datos con impacto" en L07 a L10 y "estable" en L01 a L06. Con la deriva inducida, las features y el objetivo se movieron juntos, así que no se probó una deriva conceptual pura (misma entrada, otra relación con el target) y la detección de ese caso queda sin evidencia (sección 10).

## 8. Ética y retirada

**Desempeño por subgrupo.** Zona (centro: a menos de 0,03° del Zócalo; periferia) y tamaño de la estación. Promedio de los lotes, L01–L06 / L07–L10:

| Subgrupo | MAE | Costo 3:1 | % filas "reponer" | Bicis no anticipadas por estación-hora | Esa cifra por salida media |
|---|---|---|---|---|---|
| Centro | 1,95 / 2,37 | 2,76 / 4,85 | 66,6 / 65,7 | 0,404 / 1,241 | 0,108 / 0,240 |
| Periferia | 1,64 / 1,95 | 2,27 / 3,99 | 74,5 / 72,6 | 0,315 / 1,023 | 0,110 / 0,253 |
| Grande (35+) | 2,23 / 2,69 | 3,13 / 5,61 | 75,7 / 74,7 | 0,450 / 1,459 | 0,100 / 0,233 |
| Chica (< 20) | 1,52 / 1,81 | 2,13 / 3,71 | 71,6 / 68,7 | 0,301 / 0,951 | 0,118 / 0,262 |

El centro y las estaciones grandes concentran más bicis no anticipadas en términos absolutos (razón centro/periferia de 1,15 a 1,37 y mayor/menor tamaño de 1,25 a 1,70 por lote, bajo el límite de 2 del criterio 5). Es esperable: tienen más demanda. Normalizado por las salidas medias, el faltante es casi igual entre grupos (0,10 a 0,12 en lotes estables y 0,23 a 0,26 con deriva): el modelo no desatiende a un grupo de forma sistemática. Es aceptable para el negocio, porque el servicio no se degrada más en un grupo, y para los usuarios con una reserva: el centro concentra más usuarios afectados en cifras absolutas, por lo que el criterio 5 se vigila y, si persiste 3 lotes, se reserva parte de los camiones (regla operativa, no del modelo). No se midió por nivel socioeconómico del barrio: no hay ese dato, y la zona es solo una aproximación geográfica.

**Costo de cada error.** *Subestimación* (salidas que el modelo no anticipó): lo asume el usuario, que llega a una estación sin bicicleta (viaje fallido, menos confianza en el servicio), y el operador, que pierde esa demanda; pesa 3. *Sobreestimación*: lo asume el área de operación de rebalanceo, que envía un camión que no era necesario (combustible, horas de cuadrilla) y, si el despachador pierde confianza, puede ignorar listas buenas; pesa 1. De ahí el 3:1.

**Criterios de retirada** (`docs/criterio_retirada.md`; todos usan métricas que ya registra `MONITOREO`). La respuesta "retirar" no apaga el servicio: pasa a modo respaldo.

| # | Condición | Umbral y ventana | Respuesta |
|---|---|---|---|
| 1 | El modelo no le gana a la regla de negocio (`costo_modelo` frente a `costo_linea_base`) | Costo del modelo ≥ línea base en 2 lotes seguidos, **aun después de reentrenar** | Retirar: activar el respaldo; el equipo de modelo revisa features y datos |
| 2 | Desempeño degradado sostenido (costo 3:1) | > 2,90 en 2 lotes seguidos | Ajustar: reentrenar con aprobación; si se rechazan 2 reentrenamientos seguidos, aplica el criterio 1 |
| 3 | Fuente rota (`faltantes_pct`, `filas_sin_prediccion_pct`) | > 5 % en una feature de flujo o > 5 % de filas sin predicción, en 1 lote | Ajustar: respaldo en ese lote hasta corregir la ingesta |
| 4 | Servicio no confiable (disponibilidad, 5xx) | < 99 % o > 1 % en 1 lote | Reiniciar; si el modelo no carga, la API ya responde con el respaldo |
| 5 | Trato desigual entre zonas o tamaños | Peor subgrupo > 2× el mejor, 3 lotes | Reservar camiones para ese subgrupo |

En la simulación el criterio 1 no se activó: el modelo costó 17–29 % menos que la línea base en todos los lotes. El criterio 2 se activó dos veces (L08 y L10).

**Interruptor de respaldo.** `POST /respaldo` (cabecera `X-Token`, valor tomado de `ADMIN_TOKEN`, nunca impreso) o `MODO_RESPALDO=1` al arrancar. Sin token responde 401; sin `ADMIN_TOKEN` configurado el endpoint queda deshabilitado (503). Demostración con la misma fila de la sección 5: con el modelo v4, 24,05 salidas y 22 bicis a reponer; con el interruptor activo, 19,29 y 17, con `respaldo: true` y versión `respaldo-perfil-estacional`; al apagarlo vuelve a 24,05. El mismo respaldo atiende la caída del modelo (prueba automática).

**Supervisión humana.** El juicio del PSet #1 sigue siendo adecuado y se refuerza. Como la decisión por fila sugiere reponer en 62–79 % de las filas, sin el top-k de 10 camiones por hora y el criterio del despachador la lista no sería accionable. Cambió un punto: ahora hay una segunda intervención humana, la aprobación del challenger (la da el responsable de operación, no solo el equipo de datos), porque un modelo nuevo cambia a qué estaciones van los camiones.

## 9. Resultado de negocio

Costo 3:1 por estación-hora del modelo que sirvió cada lote, contra la línea base de negocio (perfil estacional) y contra "no anticipar" (no reponer nada). Cada lote se evaluó en la iteración siguiente, cuando su target ya llegó.

| Lote | Versión | Costo modelo | Costo línea base | Costo no anticipar | Ahorro vs línea base | Ahorro vs no anticipar | Bicis no antic. (modelo) | Bicis no antic. (base) | recall@10 modelo / base |
|---|---|---|---|---|---|---|---|---|---|
| L01 | v1 | 2,36 | 2,85 | 8,13 | 17,1 % | 70,9 % | 60 mil | 125 mil | 0,59 / 0,58 |
| L02 | v1 | 2,60 | 3,45 | 11,11 | 24,8 % | 76,6 % | 77 mil | 178 mil | 0,66 / 0,66 |
| L03 | v1 | 2,11 | 2,67 | 7,96 | 21,1 % | 73,5 % | 63 mil | 135 mil | 0,57 / 0,59 |
| L04 | v1 | 2,63 | 3,39 | 10,55 | 22,6 % | 75,1 % | 72 mil | 164 mil | 0,64 / 0,65 |
| L05 | v1 | 2,05 | 2,47 | 7,68 | 16,7 % | 73,2 % | 56 mil | 118 mil | 0,54 / 0,56 |
| L06 | v1 | 2,30 | 2,84 | 8,50 | 19,1 % | 73,0 % | 59 mil | 108 mil | 0,64 / 0,63 |
| L07 (deriva) | v1 | 4,55 | 6,42 | 14,09 | 29,1 % | 67,7 % | 248 mil | 394 mil | 0,59 / 0,64 |
| L08 (deriva, disparo 1) | v1 | 4,24 | 5,86 | 13,03 | 27,7 % | 67,5 % | 222 mil | 353 mil | 0,57 / 0,57 |
| L09 (deriva) | v1 | 4,31 | 5,95 | 13,49 | 27,6 % | 68,1 % | 206 mil | 340 mil | 0,50 / 0,52 |
| L10 (deriva, disparo 2) | v3 | 3,38 | 4,50 | 9,98 | 25,0 % | 66,2 % | 152 mil | 256 mil | 0,49 / 0,51 |

![Costo por lote y ahorro; los triángulos marcan los disparos y las líneas, las promociones](img_pset4/negocio_lotes.png){width=100%}

**Lectura.** En L01–L06 el modelo ahorra 17–25 % (20,5 % sobre el costo medio; 24,5 % en promedio sobre los 10 lotes) frente a la línea base y 71–77 % frente a no anticipar, y deja 53 % menos bicis sin anticipar. Con la deriva, su costo se duplica (de ~2,3 a 4,2–4,6) y supera el umbral, pero la línea base sube más (6,4 en L07), así que el ahorro frente a ella sube a 25–29 %; frente a no anticipar baja de ~74 % a ~67 %. Sobre los 10 lotes quedan 1,22 M bicis sin anticipar frente a 2,17 M de la línea base (−44 %) y 6,84 M de no anticipar. **Efecto de los reentrenamientos:** el primero (v3) se promovió después de predecir L09, así que solo sirvió L10; el segundo (v4) se promovió al cierre y no sirvió ningún lote. Por eso la bajada de L09 a L10 (4,31 a 3,38) no puede atribuirse solo al reentrenamiento: también bajó la línea base (5,95 a 4,50), es decir, el lote era más fácil. La evidencia del efecto está en el contrafactual de la sección 6: v3 baja el costo 0,13 en L08 y 0,31 en L09, y v4 0,32 en L10, frente a la versión anterior en cada lote. Las "bicis sin anticipar" se suman por estación y ventana de 60 min; las ventanas de franjas contiguas se traslapan, así que el total no cuenta bicicletas únicas. La comparación relativa (−44 %) sí es válida.

**¿Valió la pena actuar según la predicción?** Sí en el criterio de negocio que definimos: por estación-hora, el costo del modelo es menor que el de la regla actual en los 10 lotes, con y sin deriva, y deja menos bicis sin anticipar (−44 %). Pero no en elegir *qué estaciones* atender: el recall@10 empata con la línea base sin deriva (0,61 frente a 0,61 en L01–L06; gana en 3 lotes y pierde en 3, por menos de 0,02) y queda por debajo con deriva (0,54 frente a 0,56 en promedio; 0,587 frente a 0,640 en L07), una pérdida que el reentrenamiento no corrigió. La ventaja está en cuántas bicicletas se anticipan, no en el orden de las 10 estaciones más urgentes. Dos precisiones para no sobrevender: el ahorro se mide contra un perfil fijo, mientras que un operador real adaptaría su regla ante una demanda 50 % mayor, así que el ahorro de L07–L10 es una cota superior; y el valor monetario no se estimó (no hay costo por viaje de camión ni por usuario perdido), solo el costo relativo 3:1.

## 10. Limitaciones y siguientes pasos

**Lo que no se pudo resolver.**

1. **La deriva es inducida, no observada.** El factor 1,5 es un supuesto de escenario; no prueba que el sistema reaccione igual ante un cambio real, y no se probó una deriva conceptual pura.
2. **El efecto de v4 está medido en un solo lote** (L10) y v3 sirvió solo uno; la simulación termina antes de ver a v4 en producción. Las versiones evaluadas en lotes que ya vieron al entrenar no son evidencia.
3. **El recall@10 no mejora**, y se mide solo sobre las filas con inventario GBFS (60–71 % de cada lote).
4. **Censura de la demanda y rebalanceo invisible:** se modelan salidas observadas, no demanda; las camionetas mueven bicis sin generar viajes. El modelo subestima donde más importa y no puede medir el efecto causal de la acción.
5. **Solo se atiende el riesgo de vaciado;** el de saturación (90 %) requeriría un modelo de llegadas. La decisión por fila recomienda reponer en 62–79 % de los casos y depende del top-k.
6. **Trazabilidad incompleta:** el `datos_hash` identifica el conjunto, pero no hay un snapshot inmutable de la OBT, y los runs de reentrenamiento no guardan la fecha de construcción de la OBT; `git_commit` quedó como `?` en los reentrenamientos hechos desde el contenedor.
7. **Un solo mes de test y una sola temporada** (sep-2025 a nov-2026): no se probó la estabilidad en otras épocas del año. Sin costos monetarios no se calcula retorno.
8. **CI no cubre integración real** (sección 5) y las latencias vienen de una laptop.

**Errores reales al operar** (registrados en `docs/cambios.md`): Kestra ejecuta cada tarea en un directorio temporal, así que los scripts se llaman con ruta absoluta dentro de la imagen de tareas; el monitoreo de L02 corrió antes de que el registro asíncrono de la API escribiera las predicciones y encontró 0 filas (ahora `predecir_lote.py` espera a que la cola se vacíe); el primer intento de reentrenamiento de L08 falló en 2 s (corrida `FAILED` en MLflow) porque una columna booleana de Snowflake sin nulos llegaba como `bool` (`_booleanos_a_numero` en `src/reentrenar.py`); y el mensaje de la pausa de aprobación usaba un filtro de Pebble inexistente para números.

**Qué haríamos primero si el proyecto continuara.** (1) Un modelo de llegadas para cubrir también el lado de saturación y completar el inventario proyectado. (2) Atacar el recall@10 con un objetivo de ranking sobre las estaciones críticas, porque el costo ya está cubierto. (3) Valorar en dinero un viaje de camión y un usuario sin bici para expresar el ahorro en dólares. (4) Guardar snapshots versionados de la OBT y registrar `git_commit` en cada corrida. (5) Pruebas de integración en CI con un MLflow y un Snowflake de prueba. (6) Probar el sistema con una deriva conceptual pura y con un disparador que use un intervalo de confianza en vez de un umbral fijo.
