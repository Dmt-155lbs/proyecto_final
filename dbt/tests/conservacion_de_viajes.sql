{#
  Test singular: CONSERVACION DE VIAJES entre fct_viajes y fct_flujo_estacion.

  Toda salida contada en el hecho de flujo debe corresponder a un viaje real,
  y viceversa. Si la agregacion a franjas de 15 minutos perdiera o duplicara
  viajes (un join mal hecho, una franja mal calculada), estos totales no
  cuadrarian.

  Se compara solo dentro del rango de fechas de la grilla: los viajes que
  salieron el ultimo dia del mes anterior (por el cruce de medianoche) estan
  en fct_viajes pero caen fuera de la grilla, y eso es correcto.
#}

with rango as (
    select min(fecha_key) as desde, max(fecha_key) as hasta
    from {{ ref('fct_flujo_estacion') }}
),

en_viajes as (
    select count(*) as n
    from {{ ref('fct_viajes') }} v, rango r
    where v.fecha_retiro_key between r.desde and r.hasta
),

en_flujo as (
    select sum(salidas) as n
    from {{ ref('fct_flujo_estacion') }}
)

select v.n as salidas_en_fct_viajes, f.n as salidas_en_fct_flujo
from en_viajes v, en_flujo f
where v.n <> f.n
