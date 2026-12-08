{#
  int_viajes_calidad: diagnostico de calidad, una bandera por regla.

  Este modelo NO limpia nada: solo marca. Separar el diagnostico de la
  limpieza permite (1) medir cada problema con numeros concretos para el
  documento y (2) que cada decision de limpieza en int_viajes sea
  explicita y reversible.

  Las banderas siguen el marco del curso:
    PRECISION    filas repetidas que representan el mismo evento
    COMPLETITUD  valores faltantes (y por que faltan: MCAR / MAR / MNAR)
    CONSISTENCIA el mismo dato representado de formas distintas
    VALIDEZ      valores que violan una regla del negocio o de la fisica
#}

with viajes as (
    select * from {{ ref('stg_viajes') }}
),

-- Catalogo vigente de estaciones segun GBFS. OJO: es el catalogo de HOY.
-- Una estacion que existio en 2025 y ya no esta en el feed aparecera como
-- desconocida sin ser un error del dato; por eso esa bandera no descarta.
catalogo as (
    select distinct estacion_codigo from {{ ref('stg_gbfs_information') }}
),

con_orden as (
    select
        v.*,
        cat_r.estacion_codigo is not null                               as retiro_en_catalogo,
        cat_a.estacion_codigo is not null                               as arribo_en_catalogo,
        datediff('second', v.retiro_ts, v.arribo_ts) / 60.0            as duracion_minutos,

        -- Numera las copias exactas de una misma fila del CSV.
        row_number() over (
            partition by v.huella_fila
            order by v.ingestado_en, v.archivo_origen
        )                                                               as n_copia_exacta,

        -- Numera los registros de una misma bici que arrancan en el mismo
        -- segundo. Fisicamente una bici no puede iniciar dos viajes a la vez.
        row_number() over (
            partition by v.bici_id, v.retiro_ts
            order by v.arribo_ts desc nulls last, v.ingestado_en desc
        )                                                               as n_copia_logica
    from viajes v
    left join catalogo cat_r on cat_r.estacion_codigo = v.estacion_retiro_codigo
    left join catalogo cat_a on cat_a.estacion_codigo = v.estacion_arribo_codigo
)

select
    c.*,

    -- ------------------------------------------------------------ PRECISION
    c.n_copia_exacta > 1                                                as dq_duplicado_exacto,
    c.n_copia_exacta = 1 and c.n_copia_logica > 1                       as dq_duplicado_logico,

    -- ---------------------------------------------------------- COMPLETITUD
    c.estacion_retiro_codigo is null                                    as dq_sin_estacion_retiro,
    c.estacion_arribo_codigo is null                                    as dq_sin_estacion_arribo,
    c.bici_id is null                                                   as dq_sin_bici,
    c.genero is null                                                    as dq_sin_genero,
    c.edad is null and c.edad_original is not null
        and trim(c.edad_original) <> ''                                 as dq_edad_no_numerica,
    c.edad is null                                                      as dq_sin_edad,

    -- --------------------------------------------------------- CONSISTENCIA
    c.fecha_retiro is null                                              as dq_fecha_retiro_invalida,
    c.fecha_arribo is null                                              as dq_fecha_arribo_invalida,
    -- La edad llega como '41.0': mismo dato que 41, distinta representacion.
    c.edad_original like '%.%'                                          as dq_edad_formato_decimal,
    -- El archivo de un mes debe traer viajes de ese mes. Se tolera el cruce
    -- de medianoche del ultimo dia: los archivos se parten por fecha de
    -- LLEGADA, asi que un viaje que sale el 31/07 23:50 aparece en agosto.
    to_char(c.fecha_arribo, 'YYYY-MM') <> c.periodo_archivo            as dq_fuera_de_periodo,
    -- Salida anterior al periodo del archivo, mas alla del cruce de medianoche.
    -- Caso real encontrado: salida 28/08/2022, llegada 28/11/2025 a la
    -- estacion 1000, 3.25 anios despues. No es un viaje: es una bici que
    -- reingreso al sistema. Se toma 1 dia de tolerancia para el cruce de
    -- medianoche legitimo del primer dia del mes.
    c.fecha_retiro < dateadd('day', -1, to_date(c.periodo_archivo || '-01'))
                                                                        as dq_retiro_fuera_de_periodo,

    -- -------------------------------------------------------------- VALIDEZ
    c.arribo_ts < c.retiro_ts                                           as dq_arribo_antes_de_retiro,
    c.duracion_minutos >= 0
        and c.duracion_minutos < {{ var('duracion_min_minutos') }}      as dq_duracion_muy_corta,
    c.duracion_minutos > {{ var('duracion_max_minutos') }}              as dq_duracion_muy_larga,
    c.edad is not null
        and c.edad not between {{ var('edad_min') }} and {{ var('edad_max') }}
                                                                        as dq_edad_fuera_de_rango,
    c.genero is not null and c.genero not in ('M', 'F', 'O')           as dq_genero_desconocido,
    c.estacion_retiro_codigo is not null and not c.retiro_en_catalogo  as dq_estacion_retiro_fuera_catalogo,
    c.estacion_arribo_codigo is not null and not c.arribo_en_catalogo  as dq_estacion_arribo_fuera_catalogo,
    -- Estaciones dobles ('271-272'). Se marcan para documentarlas, NO porque
    -- sean un error: existen en el catalogo GBFS con capacidad propia.
    c.estacion_retiro_codigo like '%-%'                                 as dq_estacion_retiro_doble

from con_orden c
