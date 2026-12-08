{#
  dim_estacion — grain: una cicloestacion.

  SCD tipo 1 (se sobrescribe con el valor vigente) por una razon concreta:
  el catalogo GBFS solo tiene historia desde que empezo la recoleccion, asi
  que no hay versiones pasadas que preservar para los viajes de 2025.

  La capacidad que CAMBIA en el tiempo no se pierde: vive como medida en
  fct_disponibilidad (capacidad_en_snapshot), que es donde Kimball ubica un
  atributo de estado que varia con cada medicion.

  Incluye un miembro 'DESCONOCIDA' para viajes sin estacion de arribo: asi
  la llave foranea de fct_viajes nunca es nula y el test de relationships
  valida el 100% de las filas.
#}

with estaciones as (
    select * from {{ ref('int_estaciones') }}
),

desconocida as (
    select
        'DESCONOCIDA'       as estacion_codigo,
        null::varchar       as station_id,
        'Estacion desconocida' as nombre,
        null::float         as latitud,
        null::float         as longitud,
        null::int           as capacidad,
        false               as en_catalogo_actual,
        false               as tiene_viajes_historicos,
        false               as es_estacion_doble
)

select
    md5(estacion_codigo)                                       as estacion_key,
    estacion_codigo,
    station_id                                                 as gbfs_station_id,
    coalesce(nombre, 'Estacion ' || estacion_codigo || ' (fuera del catalogo actual)')
                                                               as nombre,
    latitud,
    longitud,
    capacidad                                                  as capacidad_actual,
    case
        when capacidad is null then 'Sin dato'
        when capacidad < 20    then 'Chica (<20)'
        when capacidad < 35    then 'Mediana (20-34)'
        else                        'Grande (35+)'
    end                                                        as tamano,
    en_catalogo_actual,
    tiene_viajes_historicos,
    es_estacion_doble
from (
    select estacion_codigo, station_id, nombre, latitud, longitud, capacidad,
           en_catalogo_actual, tiene_viajes_historicos, es_estacion_doble
    from estaciones
    union all
    select * from desconocida
)
