"""El modelo cargado reproduce la metrica registrada en MLflow.

Muestra fija: 20 000 filas del test (octubre 2026, semilla 42) guardadas en
tests/fixtures/muestra_test.parquet. La metrica registrada (test_mae del run
c9d52966...) se calculo sobre los 2 028 950 filas del test, asi que en la
muestra no puede ser identica: la diferencia esperada es error de muestreo.
Tolerancia = 3 errores estandar bootstrap de la muestra (2000 remuestreos):
si el modelo es el mismo, la prueba falla por azar menos de 0,3 % de las veces;
un modelo distinto (otra version, preparacion cambiada) se sale de la banda.
"""
import json

import mlflow.sklearn
import numpy as np
import pandas as pd
import pytest

from api.esquemas import EntradaPrediccion
from src import pipeline as P
from tests.conftest import FIXTURES


@pytest.fixture(scope="module")
def modelo():
    return mlflow.sklearn.load_model(str(FIXTURES / "modelo"))


@pytest.fixture(scope="module")
def muestra():
    m = pd.read_parquet(FIXTURES / "muestra_test.parquet")
    X = m[P.columnas_entrada()].copy()
    X["fecha"] = X["fecha"].dt.strftime("%Y-%m-%d")
    for c in ("estacion_codigo", "periodo_del_dia", "tamano"):
        X[c] = X[c].astype(str)
    return X, m["y_salidas_prox_60m"].to_numpy()


def test_reproduce_mae_registrado(modelo, muestra, metricas_registradas):
    X, y = muestra
    mae = float(np.mean(np.abs(y - modelo.predict(X))))
    tol = 3 * metricas_registradas["muestra_mae_se_bootstrap"]
    assert abs(mae - metricas_registradas["test_mae_registrado"]) <= tol, (mae, tol)


def test_reproduce_costo_registrado(modelo, muestra, metricas_registradas):
    X, y = muestra
    costo = P.costo_asimetrico(y, modelo.predict(X))
    tol = 3 * metricas_registradas["muestra_costo_se_bootstrap"]
    assert abs(costo - metricas_registradas["test_costo_asimetrico_registrado"]) <= tol


def test_prediccion_determinista(modelo, muestra, metricas_registradas):
    X, _ = muestra
    a = modelo.predict(X.head(500))
    b = modelo.predict(X.head(500))
    assert np.array_equal(a, b)


def test_firma_coincide_con_esquema():
    import yaml
    mlm = yaml.safe_load((FIXTURES / "modelo" / "MLmodel").read_text(encoding="utf-8"))
    firma = [c["name"] for c in json.loads(mlm["signature"]["inputs"])]
    campos = [k for k in EntradaPrediccion.model_fields if k != "bicis_disponibles"]
    assert firma == campos == P.columnas_entrada()


def test_filas_reales_pasan_el_esquema(muestra):
    """Los rangos de Pydantic no rechazan datos reales del test."""
    X, _ = muestra
    for fila in X.head(3000).to_dict("records"):
        fila = {k: (None if isinstance(v, float) and np.isnan(v) else v) for k, v in fila.items()}
        for k in ("franja_key", "hora", "dia_semana", "es_fin_de_semana", "es_feriado",
                  "es_dia_laboral", "es_hora_pico", "es_estacion_doble"):
            fila[k] = int(fila[k])
        EntradaPrediccion(**fila)
