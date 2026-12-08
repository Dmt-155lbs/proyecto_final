{#
  int_disponibilidad: estado de cada estacion en cada snapshot GBFS.

  INCREMENTAL a proposito. El colector agrega ~680 filas cada 2 minutos; si
  este modelo se recalculara completo en cada corrida, se reprocesaria todo
  el historico una y otra vez para agregar unos pocos minutos nuevos. Es la
  "recomputacion redundante" que Chip Huyen senala como el costo oculto de
  simular tiempo real con batch. La solucion no es pasar a streaming: es
  procesar solo lo nuevo.
#}

{{
    config(
        materialized = 'incremental',
        unique_key = ['station_id', 'snapshot_utc_ts'],
        incremental_strategy = 'merge',
        on_schema_change = 'append_new_columns'
    )
}}

with estado as (
    select * from {{ ref('stg_gbfs_status') }}
    {% if is_incremental() %}
    where snapshot_utc_ts > (select coalesce(max(snapshot_utc_ts), '1900-01-01') from {{ this }})
    {% endif %}
),

estaciones as (
    select station_id, estacion_codigo, capacidad
    from {{ ref('int_estaciones') }}
    where station_id is not null
)

select
    e.snapshot_utc_ts,
    e.snapshot_ts,
    e.station_id,
    s.estacion_codigo,

    e.bicis_disponibles,
    e.bicis_deshabilitadas,
    e.anclajes_disponibles,
    e.anclajes_deshabilitados,

    -- Capacidad "en el momento": suma de los cuatro estados de un anclaje.
    -- Se compara contra la del catalogo en los tests (deben coincidir).
    e.bicis_disponibles + e.bicis_deshabilitadas
        + e.anclajes_disponibles + e.anclajes_deshabilitados      as capacidad_en_snapshot,
    s.capacidad                                                    as capacidad_catalogo,

    e.esta_instalada,
    e.permite_retiro,
    e.permite_devolucion,
    e.ultimo_reporte_ts,

    -- Fuera de servicio no es lo mismo que vacia: una estacion apagada no
    -- refleja demanda. Se separa para no contaminar el objetivo del modelo.
    not (coalesce(e.esta_instalada, false)
         and coalesce(e.permite_retiro, false)
         and coalesce(e.permite_devolucion, false))                as fuera_de_servicio,
    e.bicis_disponibles = 0                                        as esta_vacia,
    e.anclajes_disponibles = 0                                     as esta_llena
from estado e
left join estaciones s
    on s.station_id = e.station_id
