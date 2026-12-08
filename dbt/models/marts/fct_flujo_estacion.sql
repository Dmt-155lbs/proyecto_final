{#
  fct_flujo_estacion — hecho de snapshot periodico. Es la tabla de hechos
  CENTRAL del proyecto: alimenta al modelo de prediccion.

  GRAIN: una estacion x un dia x una franja de 15 minutos.

  Es DENSA a proposito: incluye las franjas donde no salio ni llego ninguna
  bicicleta, con salidas = 0 y llegadas = 0. Un modelo que predice demanda
  necesita ver los ceros; si solo existieran las filas con actividad, el
  modelo nunca aprenderia que a las 3 AM no pasa nada.

  El rango de fechas se toma de los periodos efectivamente cargados, no del
  calendario, para no inventar ceros en meses que simplemente no se cargaron.
#}

with viajes as (
    select * from {{ ref('int_viajes') }}
),

rango as (
    select
        to_date(min(periodo_archivo) || '-01')                 as desde,
        last_day(to_date(max(periodo_archivo) || '-01'))       as hasta
    from viajes
),

estaciones as (
    select estacion_key, estacion_codigo
    from {{ ref('dim_estacion') }}
    where tiene_viajes_historicos
),

fechas as (
    select d.fecha_key, d.fecha
    from {{ ref('dim_fecha') }} d
    cross join rango r
    where d.fecha between r.desde and r.hasta
),

grilla as (
    select e.estacion_key, e.estacion_codigo, f.fecha_key, fr.franja_key
    from estaciones e
    cross join fechas f
    cross join {{ ref('dim_franja') }} fr
),

salidas as (
    select
        estacion_retiro_codigo                                          as estacion_codigo,
        to_number(to_char(retiro_ts, 'YYYYMMDD'))                       as fecha_key,
        floor((hour(retiro_ts) * 60 + minute(retiro_ts)) / 15)::int    as franja_key,
        count(*)                                                        as salidas
    from viajes
    group by 1, 2, 3
),

llegadas as (
    select
        estacion_arribo_codigo                                          as estacion_codigo,
        to_number(to_char(arribo_ts, 'YYYYMMDD'))                       as fecha_key,
        floor((hour(arribo_ts) * 60 + minute(arribo_ts)) / 15)::int    as franja_key,
        count(*)                                                        as llegadas
    from viajes
    where estacion_arribo_codigo is not null and arribo_ts is not null
    group by 1, 2, 3
)

select
    g.estacion_key,
    g.fecha_key,
    g.franja_key,
    coalesce(s.salidas, 0)                                  as salidas,
    coalesce(l.llegadas, 0)                                 as llegadas,
    coalesce(l.llegadas, 0) - coalesce(s.salidas, 0)        as flujo_neto
from grilla g
left join salidas s
    on  s.estacion_codigo = g.estacion_codigo
    and s.fecha_key = g.fecha_key
    and s.franja_key = g.franja_key
left join llegadas l
    on  l.estacion_codigo = g.estacion_codigo
    and l.fecha_key = g.fecha_key
    and l.franja_key = g.franja_key
