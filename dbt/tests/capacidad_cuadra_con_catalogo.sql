{#
  Test singular: regla fisica de una cicloestacion.

  En cada snapshot, los cuatro estados posibles de un anclaje deben sumar la
  capacidad de la estacion:

      bicis disponibles + bicis deshabilitadas
    + anclajes libres   + anclajes deshabilitados  =  capacidad

  Se verifico manualmente en la exploracion del feed y se convierte en test.
  Severidad WARN, no ERROR: una estacion puede ampliarse o reducirse, y en
  ese caso el catalogo tarda en actualizarse respecto del estado en vivo.
  Una diferencia no rompe el pipeline, pero debe investigarse.
#}

{{ config(severity = 'warn') }}

select
    station_id,
    estacion_codigo,
    snapshot_ts,
    capacidad_en_snapshot,
    capacidad_catalogo
from {{ ref('int_disponibilidad') }}
where capacidad_catalogo is not null
  and capacidad_en_snapshot <> capacidad_catalogo
