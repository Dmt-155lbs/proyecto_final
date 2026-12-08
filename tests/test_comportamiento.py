"""Pruebas de comportamiento de negocio (lo que el modelo debe cumplir en el dominio)."""
import numpy as np
import pandas as pd
import pytest

from api.decision import decidir, urgencia
from tests.conftest import FILA


def _pred(cliente, **cambios):
    r = cliente.post("/predecir", json=dict(FILA, **cambios))
    assert r.status_code == 200, r.text
    return r.json()


def test_mas_actividad_reciente_no_reduce_la_demanda_media(cliente):
    """Si en la ultima hora salieron mas bicis, la demanda esperada no debe bajar.

    Un arbol de gradiente no es monotono por construccion, asi que se exige en
    promedio sobre 500 filas reales (no fila por fila).
    """
    from tests.test_modelo import FIXTURES
    import mlflow.sklearn
    from src import pipeline as P
    m = pd.read_parquet(FIXTURES / "muestra_test.parquet").head(500)
    X = m[P.columnas_entrada()].copy()
    X["fecha"] = X["fecha"].dt.strftime("%Y-%m-%d")
    for c in ("estacion_codigo", "periodo_del_dia", "tamano"):
        X[c] = X[c].astype(str)
    modelo = mlflow.sklearn.load_model(str(FIXTURES / "modelo"))
    base = modelo.predict(X)
    mas = X.assign(salidas=X["salidas"] + 3, salidas_ultima_hora=X["salidas_ultima_hora"] + 6)
    assert modelo.predict(mas).mean() > base.mean()


def test_hora_pico_laboral_supera_madrugada(cliente):
    pico = _pred(cliente)["salidas_previstas_60m"]
    madrugada = _pred(cliente, franja_key=12, hora=3, periodo_del_dia="Madrugada",
                      es_hora_pico=0, salidas=0, llegadas=0, salidas_lag_15m=0,
                      llegadas_lag_15m=0, salidas_ultima_hora=0, llegadas_ultima_hora=0,
                      salidas_mismo_momento_ayer=0, salidas_mismo_momento_semana_pasada=0,
                      llegadas_mismo_momento_semana_pasada=0)["salidas_previstas_60m"]
    assert pico > madrugada


def test_menos_bicis_nunca_reduce_la_reposicion(cliente):
    """Con la misma demanda prevista, menos inventario -> igual o mas bicis a reponer."""
    cantidades = [_pred(cliente, bicis_disponibles=b)["bicis_a_reponer"] for b in (0, 2, 5, 10, 30)]
    assert cantidades == sorted(cantidades, reverse=True)
    assert cantidades[0] > 0 and cantidades[-1] == 0


def test_estacion_vacia_se_repone_y_llena_no(cliente):
    assert _pred(cliente, bicis_disponibles=0)["decision"] == "reponer"
    assert _pred(cliente, bicis_disponibles=34)["decision"] == "sin_accion"


@pytest.mark.parametrize("pred,bicis,cap,esperado", [
    (5.0, 3, 30, ("reponer", 5, -2.0)),     # 3 - 5 = -2 < 3  -> faltan 3 - (-2) = 5
    (1.0, 20, 30, ("sin_accion", 0, 19.0)),
    (2.0, None, 30, ("sin_inventario", 0, None)),
])
def test_regla_de_decision_a_mano(pred, bicis, cap, esperado):
    assert decidir(pred, bicis, cap) == esperado


def test_urgencia_ordena_por_riesgo():
    assert urgencia(5, 1, 20) > urgencia(5, 10, 20) > urgencia(1, 10, 20)
    assert urgencia(5, None, 20) == float("-inf")
