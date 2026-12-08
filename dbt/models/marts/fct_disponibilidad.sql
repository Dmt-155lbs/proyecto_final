{#
  fct_disponibilidad — hecho de snapshot periodico.
  GRAIN: una estacion x un snapshot del feed GBFS (cada ~2 minutos).

  Es la unica tabla del modelo que responde "cuantas bicis HABIA", no
  "cuantas se movieron". Es el dato que el proyecto no podia reconstruir
  a partir de los viajes y que motivo empezar la recoleccion desde el dia 1.

  Medidas semi-aditivas: bicis_disponibles se puede promediar en el tiempo,
  pero NO sumar entre snapshots (sumar el inventario de dos momentos no
  significa nada). Se documenta para que ningun consumidor lo haga.
#}

select
    md5(d.estacion_codigo)                                          as estacion_key,
    to_number(to_char(d.snapshot_ts, 'YYYYMMDD'))                   as fecha_key,
    floor((hour(d.snapshot_ts) * 60 + minute(d.snapshot_ts)) / 15)::int
                                                                    as franja_key,
    d.snapshot_ts,
    d.snapshot_utc_ts,

    d.bicis_disponibles,
    d.bicis_deshabilitadas,
    d.anclajes_disponibles,
    d.anclajes_deshabilitados,
    d.capacidad_en_snapshot,
    round(d.bicis_disponibles / nullif(d.capacidad_en_snapshot, 0), 4)
                                                                    as ocupacion_pct,

    d.esta_vacia,
    d.esta_llena,
    d.fuera_de_servicio,
    -- Estado critico = el usuario no puede retirar o no puede devolver, con la
    -- estacion en servicio. Es el evento que el proyecto quiere anticipar.
    (d.esta_vacia or d.esta_llena) and not d.fuera_de_servicio      as es_critica
from {{ ref('int_disponibilidad') }} d
where d.estacion_codigo is not null
