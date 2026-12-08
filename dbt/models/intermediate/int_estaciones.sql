{#
  int_estaciones: catalogo unificado de estaciones.

  Une dos fuentes que no coinciden del todo:
    - el catalogo GBFS (estaciones que existen HOY, con capacidad y ubicacion)
    - los codigos que aparecen en los viajes historicos

  Una estacion que aparece en los viajes pero no en el catalogo actual no se
  descarta: pudo existir en su momento. Se incluye con atributos nulos para
  que la integridad referencial de fct_viajes se mantenga.
#}

with gbfs as (
    select
        *,
        row_number() over (
            partition by estacion_codigo order by snapshot_ts desc
        ) as n
    from {{ ref('stg_gbfs_information') }}
    where estacion_codigo is not null
),

catalogo as (
    select
        estacion_codigo,
        station_id,
        nombre,
        latitud,
        longitud,
        capacidad,
        snapshot_ts as visto_en_catalogo_ts
    from gbfs
    where n = 1
),

en_viajes as (
    select estacion_retiro_codigo as estacion_codigo from {{ ref('int_viajes') }}
    union
    select estacion_arribo_codigo from {{ ref('int_viajes') }}
    where estacion_arribo_codigo is not null
)

select
    coalesce(c.estacion_codigo, v.estacion_codigo)       as estacion_codigo,
    c.station_id,
    c.nombre,
    c.latitud,
    c.longitud,
    c.capacidad,
    c.visto_en_catalogo_ts,
    c.estacion_codigo is not null                         as en_catalogo_actual,
    v.estacion_codigo is not null                         as tiene_viajes_historicos,
    coalesce(c.estacion_codigo, v.estacion_codigo) like '%-%'
                                                          as es_estacion_doble
from catalogo c
full outer join en_viajes v
    on c.estacion_codigo = v.estacion_codigo
