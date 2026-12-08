{#
  dim_franja — grain: una franja de 15 minutos del dia (96 filas).

  Es una dimension de "hora del dia" separada de dim_fecha, como recomienda
  Kimball: combinar fecha y minuto en una sola dimension produciria ~140 mil
  filas por anio sin ganar nada.

  15 minutos es la ventana de decision del proyecto: el operador recibe una
  lista de estaciones priorizadas cada 15 minutos.
#}

with franjas as (
    select row_number() over (order by seq4()) - 1 as franja_key
    from table(generator(rowcount => 96))
),

tiempos as (
    select
        franja_key,
        time_from_parts(floor(franja_key * 15 / 60), mod(franja_key * 15, 60), 0) as hora_inicio,
        floor(franja_key * 15 / 60)::int                                           as hora
    from franjas
)

select
    franja_key,
    hora_inicio,
    dateadd('minute', 15, hora_inicio)                          as hora_fin,
    hora,
    to_char(hora_inicio, 'HH24:MI') || '-'
        || to_char(dateadd('minute', 15, hora_inicio), 'HH24:MI') as etiqueta,
    case
        when hora < 6  then 'Madrugada'
        when hora < 12 then 'Manana'
        when hora < 15 then 'Mediodia'
        when hora < 20 then 'Tarde'
        else 'Noche'
    end                                                         as periodo_del_dia,
    -- Picos de commute de Ecobici. Se validan en el EDA contra el volumen real.
    hora between 7 and 9 or hora between 17 and 19              as es_hora_pico
from tiempos
