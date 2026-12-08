{#
  Tests genericos propios. Equivalen a dbt_utils.expression_is_true y
  dbt_utils.unique_combination_of_columns, pero sin agregar una dependencia
  externa al proyecto (menos cosas que pueden fallar al reproducirlo).

  Un test de dbt pasa cuando la consulta devuelve CERO filas: cada fila
  devuelta es un registro que viola la regla.

  column_name se acepta aunque no se use: dbt lo pasa automaticamente cuando
  el test se declara a nivel de columna en vez de a nivel de modelo.
#}

{% test expresion_verdadera(model, expresion, column_name=none) %}
select *
from {{ model }}
where not ({{ expresion }})
{% endtest %}


{% test combinacion_unica(model, columnas) %}
select
    {{ columnas | join(', ') }},
    count(*) as repeticiones
from {{ model }}
group by {{ columnas | join(', ') }}
having count(*) > 1
{% endtest %}
