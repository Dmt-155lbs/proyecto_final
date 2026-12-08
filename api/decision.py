"""De la prediccion a la accion del PSet #1.

El modelo predice el cuantil 0.75 de las salidas en los proximos 60 min (la
perdida 3:1 hace que convenga sobreestimar un poco). La accion es la del
PSet #1: con el inventario actual, ¿la estacion cae por debajo del 10 % de su
capacidad antes de una hora? Si cae, se recomienda reponer y cuantas bicis.

    inventario_proyectado = bicis_disponibles - salidas_previstas_60m
    reponer  si inventario_proyectado < 10 % de la capacidad
    bicis_a_reponer = ceil(10 % capacidad - inventario_proyectado)

Las llegadas no se restan a proposito: el modelo registrado solo predice
salidas, y suponer cero llegadas es la lectura conservadora (avisa antes).
En el flujo por lotes, ademas, las estaciones se ordenan por urgencia y el
despachador atiende las k primeras de cada hora (top-k del PSet #1).
"""
from __future__ import annotations

import math
from typing import Optional

UMBRAL_BAJO = 0.10


def decidir(prediccion: float, bicis_disponibles: Optional[float],
            capacidad: Optional[float]) -> tuple[str, int, Optional[float]]:
    """Devuelve (decision, bicis_a_reponer, inventario_proyectado)."""
    if bicis_disponibles is None or capacidad is None or capacidad != capacidad:
        return "sin_inventario", 0, None
    proyectado = float(bicis_disponibles) - float(prediccion)
    minimo = UMBRAL_BAJO * float(capacidad)
    if proyectado < minimo:
        return "reponer", int(math.ceil(minimo - proyectado)), round(proyectado, 3)
    return "sin_accion", 0, round(proyectado, 3)


def urgencia(prediccion: float, bicis_disponibles: Optional[float],
             capacidad: Optional[float]) -> float:
    """Cuanto (en fraccion de la capacidad) cae el inventario proyectado bajo el 10 %.

    Mayor = mas urgente. Sirve para ordenar el top-k del despachador.
    """
    if bicis_disponibles is None or capacidad is None or capacidad != capacidad:
        return float("-inf")
    cap = max(float(capacidad), 1.0)
    return (UMBRAL_BAJO * cap - (float(bicis_disponibles) - float(prediccion))) / cap
