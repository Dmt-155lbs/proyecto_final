{#
  rpt_calidad_viajes: evidencia numerica del diagnostico de calidad.

  Una fila por regla con filas afectadas y porcentaje. Esta tabla alimenta
  directamente la seccion de Data Quality del documento tecnico: cada numero
  que se cita ahi sale de aqui y se puede reproducir con `dbt run`.

  Se calcula en UNA sola pasada (todos los count_if en el mismo SELECT) para
  no escanear ~20 millones de filas una vez por regla.
#}

{% set reglas = [
    ('PRECISION',    'dq_duplicado_exacto',               'Fila identica repetida en el CSV'),
    ('PRECISION',    'dq_duplicado_logico',               'Misma bici inicia dos viajes en el mismo segundo'),
    ('COMPLETITUD',  'dq_sin_estacion_retiro',            'Sin estacion de retiro'),
    ('COMPLETITUD',  'dq_sin_estacion_arribo',            'Sin estacion de arribo'),
    ('COMPLETITUD',  'dq_sin_bici',                       'Sin identificador de bicicleta'),
    ('COMPLETITUD',  'dq_sin_genero',                     'Sin genero'),
    ('COMPLETITUD',  'dq_sin_edad',                       'Sin edad'),
    ('CONSISTENCIA', 'dq_edad_formato_decimal',           'Edad escrita como decimal (41.0)'),
    ('CONSISTENCIA', 'dq_edad_no_numerica',               'Edad con texto no convertible a numero'),
    ('CONSISTENCIA', 'dq_fecha_retiro_invalida',          'Fecha de retiro en formato no reconocible'),
    ('CONSISTENCIA', 'dq_fecha_arribo_invalida',          'Fecha de arribo en formato no reconocible'),
    ('CONSISTENCIA', 'dq_fuera_de_periodo',               'Viaje cuya fecha de arribo no cae en el mes del archivo'),
    ('VALIDEZ',      'dq_retiro_fuera_de_periodo',        'Salida anterior al mes del archivo (reingreso de bici)'),
    ('VALIDEZ',      'dq_arribo_antes_de_retiro',         'Llegada anterior a la salida'),
    ('VALIDEZ',      'dq_duracion_muy_corta',             'Duracion menor a 1 minuto'),
    ('VALIDEZ',      'dq_duracion_muy_larga',             'Duracion mayor a 24 horas'),
    ('VALIDEZ',      'dq_edad_fuera_de_rango',            'Edad fuera de 16-90 anos'),
    ('VALIDEZ',      'dq_genero_desconocido',             'Genero fuera de M/F/O'),
    ('VALIDEZ',      'dq_estacion_retiro_fuera_catalogo', 'Estacion de retiro ausente del catalogo GBFS actual'),
    ('VALIDEZ',      'dq_estacion_arribo_fuera_catalogo', 'Estacion de arribo ausente del catalogo GBFS actual'),
    ('VALIDEZ',      'dq_estacion_retiro_doble',          'Estacion doble (ej. 271-272), valida en el catalogo')
] %}

with conteos as (
    select
        count(*) as total,
        {%- for dim, col, desc in reglas %}
        count_if({{ col }}) as {{ col }}{{ "," if not loop.last }}
        {%- endfor %}
    from {{ ref('int_viajes_calidad') }}
)

{% for dim, col, desc in reglas %}
select
    '{{ dim }}'                                     as dimension,
    '{{ col }}'                                     as regla,
    '{{ desc }}'                                    as descripcion,
    {{ col }}                                       as filas_afectadas,
    total                                           as filas_totales,
    round(100.0 * {{ col }} / nullif(total, 0), 4)  as pct_afectado
from conteos
{% if not loop.last %}union all{% endif %}
{% endfor %}
