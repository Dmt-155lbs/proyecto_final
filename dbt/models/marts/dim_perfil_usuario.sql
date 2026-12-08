{#
  dim_perfil_usuario — grain: una combinacion de genero x rango de edad.

  Los datos abiertos NO traen identificador de usuario (por privacidad), asi
  que no existe una dimension "usuario". Lo que si existe es un perfil
  demografico: una mini-dimension de 28 filas (4 generos x 7 rangos).
  Se genera completa, no a partir de los datos, para que todas las
  combinaciones existan aunque alguna no aparezca en un mes dado.
#}

with generos as (
    select column1 as genero from values ('M'), ('F'), ('O'), ('Desconocido')
),

rangos as (
    select column1 as rango_edad, column2 as orden from values
        ('16-24', 1), ('25-34', 2), ('35-44', 3), ('45-54', 4),
        ('55-64', 5), ('65+', 6), ('Desconocido', 7)
)

select
    md5(g.genero || '|' || r.rango_edad)   as perfil_key,
    g.genero,
    r.rango_edad,
    r.orden                                as orden_rango
from generos g
cross join rangos r
