"""Configuracion comun de las pruebas.

En CI no hay servidor de MLflow ni Snowflake: la API carga la copia del
champion exportada con mlflow.sklearn.save_model en tests/fixtures/modelo y
el registro de predicciones queda solo en memoria.
"""
import copy
import json
import os
import sys
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[1]
FIXTURES = RAIZ / "tests" / "fixtures"
sys.path.insert(0, str(RAIZ))

os.environ.setdefault("MODELO_URI", str(FIXTURES / "modelo"))
os.environ.setdefault("REGISTRO_DESTINO", "ninguno")
os.environ.setdefault("MODELO_REFRESCO_S", "0")
os.environ["ADMIN_TOKEN"] = "token-de-prueba"

# Fila escrita a mano: estacion 001 (35 anclajes), miercoles 18-nov-2026, 08:00,
# hora pico de un dia laboral, con actividad reciente moderada.
FILA = {
    "estacion_codigo": "001", "franja_key": 32, "fecha": "2026-11-18",
    "latitud": 19.4338, "longitud": -99.1680, "capacidad_actual": 35,
    "hora": 8, "dia_semana": 3, "salidas": 3, "llegadas": 1,
    "salidas_lag_15m": 2, "llegadas_lag_15m": 0, "salidas_ultima_hora": 7,
    "llegadas_ultima_hora": 2, "salidas_mismo_momento_ayer": 4,
    "salidas_mismo_momento_semana_pasada": 3,
    "llegadas_mismo_momento_semana_pasada": 1, "es_fin_de_semana": 0,
    "es_feriado": 0, "es_dia_laboral": 1, "es_hora_pico": 1,
    "es_estacion_doble": 0, "periodo_del_dia": "Manana",
    "tamano": "Grande (35+)", "bicis_disponibles": 6,
}


@pytest.fixture
def fila():
    return copy.deepcopy(FILA)


@pytest.fixture(scope="session")
def metricas_registradas():
    return json.loads((FIXTURES / "metricas_registradas.json").read_text(encoding="utf-8"))


def _cliente():
    from fastapi.testclient import TestClient
    import importlib
    import api.modelo, api.main
    importlib.reload(api.modelo)
    importlib.reload(api.main)
    return TestClient(api.main.app)


@pytest.fixture(scope="session")
def cliente():
    with _cliente() as c:
        yield c


@pytest.fixture
def cliente_nuevo():
    """Cliente con estado propio (para pruebas que cambian variables de entorno)."""
    return _cliente
