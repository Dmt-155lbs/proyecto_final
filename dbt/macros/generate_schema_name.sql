{#
  Por defecto dbt concatena el schema del target con el schema del modelo,
  produciendo nombres como SILVER_GOLD. Aqui se sobreescribe ese
  comportamiento para que el schema declarado en dbt_project.yml se use tal
  cual: asi las capas quedan como SILVER y GOLD, que es como se describen en
  el documento tecnico y como las espera Spark al leer Gold.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
