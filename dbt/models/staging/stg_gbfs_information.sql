{#
  stg_gbfs_information: aplana el catalogo de estaciones.
  station_id es el identificador interno del feed ('1', '2', ...);
  short_name es el codigo que aparece en los viajes ('001', '271-272').
  El cruce entre ambas fuentes se hace por short_name.
#}

select
    r.snapshot_ts,
    e.value:station_id::varchar                             as station_id,
    e.value:short_name::varchar                             as estacion_codigo,
    e.value:name::varchar                                   as nombre,
    e.value:lat::float                                      as latitud,
    e.value:lon::float                                      as longitud,
    e.value:capacity::int                                   as capacidad,
    r._ingestado_en                                         as ingestado_en
from {{ source('bronze', 'raw_gbfs') }} r,
     lateral flatten(input => r.payload:data:stations) e
where r.feed = 'information'
