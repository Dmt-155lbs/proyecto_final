{#
  stg_gbfs_status: aplana la respuesta del feed station_status.
  Bronze guarda una fila por llamada a la API; aqui pasa a una fila por
  estacion y por snapshot.
#}

select
    r.snapshot_ts                                           as snapshot_utc_ts,
    -- Consistencia: el colector guarda en UTC, pero los viajes vienen en hora
    -- local de CDMX. Sin esta conversion, cada snapshot quedaria desfasado
    -- 6 horas respecto de los viajes con los que se cruza.
    -- CDMX no tiene horario de verano desde 2022; CONVERT_TIMEZONE lo maneja.
    convert_timezone('UTC', 'America/Mexico_City', r.snapshot_ts)::timestamp_ntz
                                                            as snapshot_ts,
    to_timestamp_ntz(r.last_updated)                        as feed_actualizado_ts,
    e.value:station_id::varchar                             as station_id,
    e.value:num_bikes_available::int                        as bicis_disponibles,
    e.value:num_bikes_disabled::int                         as bicis_deshabilitadas,
    e.value:num_docks_available::int                        as anclajes_disponibles,
    e.value:num_docks_disabled::int                         as anclajes_deshabilitados,
    -- Consistencia: GBFS v1 representa estos booleanos como enteros 0/1, y un
    -- VARIANT entero no se puede castear directo a BOOLEAN en Snowflake.
    e.value:is_installed::int = 1                           as esta_instalada,
    e.value:is_renting::int = 1                             as permite_retiro,
    e.value:is_returning::int = 1                           as permite_devolucion,
    to_timestamp_ntz(e.value:last_reported::int)            as ultimo_reporte_ts,
    r._ingestado_en                                         as ingestado_en
from {{ source('bronze', 'raw_gbfs') }} r,
     lateral flatten(input => r.payload:data:stations) e
where r.feed = 'status'
