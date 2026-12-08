{#
  int_viajes: viajes limpios. Aplica las decisiones del diagnostico de
  calidad (int_viajes_calidad). Cada decision esta justificada aqui y
  resumida en docs/calidad_de_datos.md.

  Principio rector: se ELIMINA un viaje solo cuando el evento no pudo haber
  ocurrido o esta contado dos veces. Si el viaje es real pero un atributo
  esta mal (edad, genero), se corrige el atributo y el viaje se conserva:
  la salida y la llegada ocurrieron igual, y son justamente lo que el
  proyecto necesita contar.

  | Problema                        | Accion                  | Por que                                    |
  |---------------------------------|-------------------------|--------------------------------------------|
  | Duplicado exacto                | eliminar copias         | es el mismo viaje contado dos veces        |
  | Misma bici, mismo segundo       | conservar uno           | una bici no inicia dos viajes a la vez     |
  | Llegada antes de la salida      | eliminar                | fisicamente imposible, no hay dato fiable  |
  | Fecha no reconocible            | eliminar                | no se puede ubicar el viaje en el tiempo   |
  | Duracion < 1 minuto             | eliminar                | desanclar y volver a anclar no es demanda  |
  | Salida anterior al periodo      | eliminar                | reingreso de una bici, no un viaje real    |
  | Duracion > 24 horas             | conservar, marcar       | el movimiento fue real; es atipico         |
  | Genero '?'                      | pasar a NULL            | es un faltante disfrazado, no una categoria|
  | Edad no numerica o fuera rango  | pasar a NULL            | no se imputa con la media (ver doc)        |
  | Estacion fuera del catalogo     | conservar, marcar       | el catalogo es el de HOY; pudo existir     |
  | Estacion doble ('271-272')      | conservar sin cambios   | existe en el catalogo con capacidad propia |
#}

with calidad as (
    select * from {{ ref('int_viajes_calidad') }}
),

filtrado as (
    select *
    from calidad
    where not dq_duplicado_exacto
      and not dq_duplicado_logico
      and not coalesce(dq_arribo_antes_de_retiro, false)
      and not dq_fecha_retiro_invalida
      and retiro_ts is not null
      and not coalesce(dq_duracion_muy_corta, false)
      and not coalesce(dq_retiro_fuera_de_periodo, false)
)

select
    -- Llave determinista: la misma bici no puede arrancar dos viajes en el
    -- mismo segundo. Al ser determinista, recargar un mes produce las mismas
    -- llaves (idempotencia de punta a punta).
    md5(bici_id || '|' || to_varchar(retiro_ts))                       as viaje_id,
    bici_id,

    estacion_retiro_codigo,
    estacion_arribo_codigo,
    retiro_ts,
    arribo_ts,
    duracion_minutos,

    -- Atributos corregidos
    iff(genero in ('M', 'F', 'O'), genero, null)                        as genero,
    iff(edad between {{ var('edad_min') }} and {{ var('edad_max') }}, edad, null)
                                                                        as edad,

    -- Marcas que viajan con el dato en vez de eliminarlo
    coalesce(dq_duracion_muy_larga, false)                              as es_duracion_atipica,
    estacion_arribo_codigo is null or arribo_ts is null                 as es_viaje_sin_cierre,
    dq_estacion_retiro_fuera_catalogo                                   as retiro_fuera_catalogo,
    dq_estacion_arribo_fuera_catalogo                                   as arribo_fuera_catalogo,
    estacion_retiro_codigo = estacion_arribo_codigo                     as es_viaje_circular,

    periodo_archivo,
    archivo_origen,
    ingestado_en
from filtrado
