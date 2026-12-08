{#
  stg_viajes: renombra y tipa los viajes crudos. CERO logica de negocio.

  Los casts usan TRY_* a proposito: un valor que no se puede convertir queda
  en NULL en vez de tumbar el modelo. Cuantos valores terminan en NULL por
  esta razon se mide en int_viajes_calidad y se reporta como problema de
  consistencia/validez.

  Consistencia de fechas: se intentan dos formatos. Primero DD/MM/YYYY (el
  formato mexicano, dominante en los archivos) y despues YYYY-MM-DD. El orden
  importa: '01/02/2026' es 1 de febrero, no 2 de enero.
#}

with fuente as (
    select
        *,
        -- Huella de la fila original completa. Sirve para detectar duplicados
        -- EXACTOS (la definicion de "precision" del curso) sin depender de
        -- los casts: dos filas identicas en el CSV tienen la misma huella.
        md5(concat_ws('|',
            coalesce(genero_usuario, ''), coalesce(edad_usuario, ''),
            coalesce(bici, ''),
            coalesce(ciclo_estacion_retiro, ''), coalesce(fecha_retiro, ''),
            coalesce(hora_retiro, ''),
            coalesce(ciclo_estacion_arribo, ''), coalesce(fecha_arribo, ''),
            coalesce(hora_arribo, '')
        )) as huella_fila
    from {{ source('bronze', 'raw_viajes') }}
),

tipado as (
    select
        -- usuario
        nullif(trim(genero_usuario), '')                            as genero,
        try_to_number(nullif(trim(edad_usuario), ''), 10, 1)        as edad_decimal,

        -- bicicleta (dimension degenerada)
        nullif(trim(bici), '')                                      as bici_id,

        -- estaciones: se conservan como texto. Los codigos llevan ceros a la
        -- izquierda ('064') y algunos son compuestos ('271-272'); convertirlos
        -- a numero romperia el cruce con el catalogo GBFS.
        nullif(trim(ciclo_estacion_retiro), '')                     as estacion_retiro_codigo,
        nullif(trim(ciclo_estacion_arribo), '')                     as estacion_arribo_codigo,

        -- fechas y horas
        coalesce(
            try_to_date(trim(fecha_retiro), 'DD/MM/YYYY'),
            try_to_date(trim(fecha_retiro), 'YYYY-MM-DD')
        )                                                           as fecha_retiro,
        try_to_time(trim(hora_retiro))                              as hora_retiro,
        coalesce(
            try_to_date(trim(fecha_arribo), 'DD/MM/YYYY'),
            try_to_date(trim(fecha_arribo), 'YYYY-MM-DD')
        )                                                           as fecha_arribo,
        try_to_time(trim(hora_arribo))                              as hora_arribo,

        -- valores originales, para poder auditar los casts fallidos
        fecha_retiro                                                as fecha_retiro_original,
        edad_usuario                                                as edad_original,

        huella_fila,

        -- metadatos de ingesta
        _periodo                                                    as periodo_archivo,
        _archivo_origen                                             as archivo_origen,
        _ingestado_en                                               as ingestado_en
    from fuente
)

select
    *,
    iff(edad_decimal is null, null, round(edad_decimal)::int)       as edad,
    timestamp_ntz_from_parts(fecha_retiro, hora_retiro)             as retiro_ts,
    timestamp_ntz_from_parts(fecha_arribo, hora_arribo)             as arribo_ts
from tipado
