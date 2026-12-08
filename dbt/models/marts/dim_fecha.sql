{#
  dim_fecha — grain: un dia calendario.

  Se genera como una secuencia continua de fechas (date spine) en vez de
  derivarla de los viajes: asi un dia sin ningun viaje (un cierre, una falla
  del publicador) sigue existiendo en la dimension y se vuelve visible como
  hueco, en lugar de desaparecer silenciosamente.
#}

with secuencia as (
    select
        dateadd('day', row_number() over (order by seq4()) - 1, '2024-01-01'::date) as fecha
    from table(generator(rowcount => 1461))   -- 2024-01-01 .. 2027-12-31
),

feriados as (
    select fecha::date as fecha, nombre from {{ ref('feriados_mx') }}
)

select
    to_number(to_char(s.fecha, 'YYYYMMDD'))           as fecha_key,
    s.fecha,
    year(s.fecha)                                      as anio,
    quarter(s.fecha)                                   as trimestre,
    month(s.fecha)                                     as mes,
    to_char(s.fecha, 'YYYY-MM')                        as anio_mes,
    day(s.fecha)                                       as dia_del_mes,
    dayofweekiso(s.fecha)                              as dia_semana,       -- 1 = lunes
    decode(dayofweekiso(s.fecha),
        1, 'Lunes', 2, 'Martes', 3, 'Miercoles', 4, 'Jueves',
        5, 'Viernes', 6, 'Sabado', 7, 'Domingo')       as nombre_dia,
    weekiso(s.fecha)                                   as semana_iso,
    dayofweekiso(s.fecha) in (6, 7)                    as es_fin_de_semana,
    f.fecha is not null                                as es_feriado,
    f.nombre                                           as nombre_feriado,
    -- Dia laboral = ni fin de semana ni feriado. Es la distincion que mas
    -- cambia el patron de uso de Ecobici (commute vs. recreativo).
    dayofweekiso(s.fecha) not in (6, 7) and f.fecha is null
                                                       as es_dia_laboral
from secuencia s
left join feriados f on f.fecha = s.fecha
