# Batch vs. streaming

## Decisión

El pipeline es **batch**. La pieza de GBFS, con más precisión, es **micro-batch
sobre una fuente de polling**: mismo modelo de ejecución que batch (una corrida
acotada, programada, que termina), pero a cadencia corta. No hay streaming en
ninguna parte.

## Por qué batch alcanza hoy

**1. Predecir cada 15 minutos es *batch prediction*, no *online prediction*.**
Chip Huyen distingue entre generar predicciones periódicamente, *antes* de que
alguien las pida (batch), y generarlas a demanda cuando llega la solicitud
(online), donde la latencia es crítica. En este proyecto nadie espera una
respuesta instantánea: un flow corre cada 15 minutos, produce una lista de
estaciones priorizadas y termina. Es batch por definición.

**2. GBFS es una vista materializada consultada por polling, no un stream.** El
feed publica el estado *actual* de cada estación y lo sobrescribe (`ttl` de 10
segundos). No es un log de eventos que fluye entre servicios, que es lo que
Huyen llama *streaming data*. Una vista materializada, según el mismo artículo,
se refresca "periódicamente, cada pocos minutos, o vía un change stream". Tomar
una foto cada 2 minutos es exactamente el primer patrón.

**3. El horizonte de decisión tolera la latencia.** Una camioneta de rebalanceo
tarda 20 a 30 minutos en llegar a una estación. Una predicción con hasta 15
minutos de antigüedad, sobre un horizonte de 30 a 60 minutos, sigue siendo útil
para esa decisión. No es un sistema de frenado ni una transacción financiera.

**4. La frecuencia de las fuentes no lo permitiría de todas formas.** Los viajes
se publican una vez al mes, con un mes de retraso. Ningún motor de streaming
acelera un archivo que el publicador todavía no subió.

**5. El costo operativo de streaming no tiene contrapartida.** Kafka o Flink
implican cómputo distribuido permanente, manejo de estado, reprocesos difíciles
(en batch, un query fallido se reintenta; en streaming no es tan simple) y
guardias 24/7. Todo eso se paga solo si hay un requisito de latencia que lo
exija. Aquí no lo hay.

## El costo oculto del micro-batch, y cómo se evita

Si cada corrida recalculara la ventana completa desde cero, se reprocesaría el
histórico entero para agregar unos pocos minutos: la *recomputación redundante*
que Huyen señala como el precio de simular tiempo real con batch.

La solución no es cambiar de paradigma. `int_disponibilidad` es un **modelo
incremental de dbt**: cada corrida procesa solo los snapshots posteriores al
último ya cargado. Y el `COPY INTO` con `PURGE = TRUE` nunca carga dos veces el
mismo archivo del stage.

## Qué tendría que cambiar para justificar streaming

| Cambio en el caso de uso | Por qué exigiría streaming |
|---|---|
| Una app que **reserva** una bici o un anclaje en tiempo real | Aparece un consumidor a demanda, sensible a latencia: *online prediction* |
| Alertar un vaciado **en segundos** para despachar rebalanceo de emergencia | Es monitoreo en tiempo real: importa el tiempo medio de detección |
| Detectar rachas: "10 retiros en 2 minutos en la misma estación" | Cómputo *stateful* sobre el orden de los eventos, mal resuelto recalculando por lotes |
| Ecobici publicara un **stream push** de eventos (cada retiro y devolución) | Habría un log de eventos real, no una foto que se sobrescribe |
| El muestreo bajara a segundos en toda la red | Recalcular la ventana en cada corrida dejaría de caber en el tiempo disponible |

Ninguna de estas condiciones se cumple hoy. Si alguna apareciera, lo razonable
sería migrar **solo esa pieza** (por ejemplo, las alertas) a streaming y dejar el
resto del pipeline en batch.
