{#
  fct_viajes — hecho transaccional.
  GRAIN: un viaje (una bicicleta que sale de una estacion y llega a otra).

  dim_estacion participa dos veces (role-playing dimension): una como
  estacion de retiro y otra como estacion de arribo.
  bici_id queda como dimension degenerada: identifica al viaje pero no tiene
  atributos propios que justifiquen una tabla aparte.
#}

with viajes as (
    select * from {{ ref('int_viajes') }}
)

select
    viaje_id,
    bici_id,

    md5(estacion_retiro_codigo)                                     as estacion_retiro_key,
    md5(coalesce(estacion_arribo_codigo, 'DESCONOCIDA'))            as estacion_arribo_key,

    to_number(to_char(retiro_ts, 'YYYYMMDD'))                       as fecha_retiro_key,
    floor((hour(retiro_ts) * 60 + minute(retiro_ts)) / 15)::int    as franja_retiro_key,
    to_number(to_char(arribo_ts, 'YYYYMMDD'))                       as fecha_arribo_key,
    floor((hour(arribo_ts) * 60 + minute(arribo_ts)) / 15)::int    as franja_arribo_key,

    md5(
        coalesce(genero, 'Desconocido') || '|' ||
        case
            when edad is null then 'Desconocido'
            when edad < 25 then '16-24'
            when edad < 35 then '25-34'
            when edad < 45 then '35-44'
            when edad < 55 then '45-54'
            when edad < 65 then '55-64'
            else '65+'
        end
    )                                                               as perfil_key,

    retiro_ts,
    arribo_ts,

    -- medida
    duracion_minutos,

    -- marcas de calidad que viajan con el hecho
    es_duracion_atipica,
    es_viaje_circular,
    es_viaje_sin_cierre
from viajes
