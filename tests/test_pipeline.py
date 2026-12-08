"""Pruebas unitarias de src/pipeline.py y src/datos.py con datos escritos a mano."""
import numpy as np
import pandas as pd
import pytest

from src.datos import cortes_temporales, separar_train_test
from src.pipeline import (FeaturesDerivadas, PerfilCostoRegressor, PerfilEstacional,
                          PerfilEstacionalRegressor, costo_asimetrico, metricas,
                          recall_at_k, urgencia)


def _filas_perfil():
    """Estacion A (dia 1, hora 8, laboral): y = 2 y 6. Estacion B: y = 0 y 0. Media global = 2."""
    base = {"dia_semana": 1, "hora": 8, "es_dia_laboral": 1}
    X = pd.DataFrame([{"estacion_codigo": e, **base} for e in ["A", "A", "B", "B"]])
    return X, np.array([2.0, 6.0, 0.0, 0.0])


def test_costo_asimetrico_a_mano():
    """y=[3,0], yhat=[1,2]: subestima 2 (peso 3) y sobreestima 2 (peso 1) -> (6+2)/2 = 4."""
    assert costo_asimetrico([3, 0], [1, 2]) == pytest.approx(4.0)
    # con pesos 1:1 es el MAE: (2+2)/2 = 2
    assert costo_asimetrico([3, 0], [1, 2], w_fn=1, w_fp=1) == pytest.approx(2.0)
    # prediccion perfecta -> costo 0
    assert costo_asimetrico([1, 2, 3], [1, 2, 3]) == 0.0


def test_metricas_a_mano():
    """MAE, RMSE y bicis no anticipadas sobre dos puntos."""
    m = metricas([3, 0], [1, 2])
    assert m["mae"] == pytest.approx(2.0)
    assert m["rmse"] == pytest.approx(2.0)
    assert m["costo_asimetrico"] == pytest.approx(4.0)
    assert m["bicis_no_anticipadas_media"] == pytest.approx(1.0)  # (2 + 0) / 2


def test_features_derivadas_franja_ciclica_y_actividad_reciente():
    X = pd.DataFrame({"franja_key": [0, 95, 48],
                      "salidas": [1.0, np.nan, 2.0],
                      "salidas_ultima_hora": [3.0, 4.0, np.nan]})
    out = FeaturesDerivadas().fit(X).transform(X)
    # la franja 0 es (sin 0, cos 1); la 95 queda a 1/96 de vuelta: casi iguales
    assert out.loc[0, "franja_sin"] == pytest.approx(0.0, abs=1e-6)
    assert out.loc[0, "franja_cos"] == pytest.approx(1.0, abs=1e-6)
    assert abs(out.loc[1, "franja_sin"] - out.loc[0, "franja_sin"]) < 0.07
    assert abs(out.loc[1, "franja_cos"] - out.loc[0, "franja_cos"]) < 0.01
    # franja 48 = mediodia: coseno -1
    assert out.loc[2, "franja_cos"] == pytest.approx(-1.0, abs=1e-6)
    # salidas_recientes_75m = salidas + salidas_ultima_hora con NaN -> 0
    assert out["salidas_recientes_75m"].tolist() == [4.0, 4.0, 2.0]
    # no modifica la entrada
    assert "franja_sin" not in X.columns


def test_perfil_estacional_suavizado_jerarquico_a_mano():
    """m=1: nivel3 = 10/3, nivel2 = 34/9, nivel1 = 106/27 (calculado a mano)."""
    X, y = _filas_perfil()
    p = PerfilEstacional(m=1.0).fit(X, y)
    assert p.global_ == pytest.approx(2.0)
    pred = p.transform(X.iloc[:1])["perfil_estacional"].iloc[0]
    assert pred == pytest.approx(106 / 27, rel=1e-5)


def test_perfil_estacional_converge_a_la_media_con_muchos_datos():
    """Una estacion-hora vista 200 veces con y=6 queda cerca de 6 aunque haya otra con y=0."""
    base = {"dia_semana": 1, "hora": 8, "es_dia_laboral": 1}
    X = pd.DataFrame([{"estacion_codigo": e, **base} for e in ["A"] * 200 + ["B"] * 200])
    y = np.array([6.0] * 200 + [0.0] * 200)
    p = PerfilEstacional().fit(X, y)
    pa = p.transform(X.iloc[[0]])["perfil_estacional"].iloc[0]
    pb = p.transform(X.iloc[[200]])["perfil_estacional"].iloc[0]
    assert abs(pa - 6.0) < 0.05
    assert abs(pb - 0.0) < 0.05


def test_perfil_estacional_estacion_nueva_usa_media_global():
    X, y = _filas_perfil()
    p = PerfilEstacional(m=10).fit(X, y)
    nueva = pd.DataFrame([{"estacion_codigo": "Z", "dia_semana": 1, "hora": 8, "es_dia_laboral": 1}])
    assert p.transform(nueva)["perfil_estacional"].iloc[0] == pytest.approx(2.0)


def test_perfil_estacional_transform_no_usa_y():
    """Sin fuga: transform solo depende de X; el y de las filas transformadas no entra."""
    X, y = _filas_perfil()
    p = PerfilEstacional(m=1.0).fit(X, y)
    X1 = X.copy()
    X1["y_salidas_prox_60m"] = 100.0
    X2 = X.copy()
    X2["y_salidas_prox_60m"] = -5.0
    a = p.transform(X1)["perfil_estacional"].to_numpy()
    b = p.transform(X2)["perfil_estacional"].to_numpy()
    assert np.array_equal(a, b)
    # y cambiar el y de fit no cambia lo ya ajustado
    assert np.array_equal(a, p.transform(X)["perfil_estacional"].to_numpy())


def test_perfil_costo_factor_en_grilla_y_no_menor_al_perfil():
    """El factor c queda en [0.8, 2.5] y su costo en train no supera al del perfil (c=1)."""
    X, y = _filas_perfil()
    base = PerfilEstacionalRegressor(m=1.0).fit(X, y)
    costo = PerfilCostoRegressor(m=1.0).fit(X, y)
    assert 0.8 <= costo.factor_ <= 2.5
    assert costo_asimetrico(y, costo.predict(X)) <= costo_asimetrico(y, base.predict(X)) + 1e-9


def test_urgencia_a_mano():
    """Capacidad 20, 3 bicis, salen 2 -> proy 1; piso 10% = 2 -> (2-1)/20 = 0.05."""
    assert urgencia(3, 20, salidas_pred=2)[()] == pytest.approx(0.05)
    # 19 bicis, llegan 0: proy 19 > 90%*20=18 -> (19-18)/20 = 0.05
    assert urgencia(19, 20)[()] == pytest.approx(0.05)
    # inventario sano -> negativo
    assert urgencia(10, 20)[()] < 0


def test_recall_at_k_frame_pequeno():
    d = pd.DataFrame({
        "fecha": ["2026-10-30"] * 7,
        "franja_key": [0, 0, 0, 1, 4, 4, 4],
        "estacion_codigo": list("abcabc") + ["a"],
        "y_critica_prox_60m": [0, 1, 1, 1, 0, 0, 0],
        "score": [0.9, 0.5, 0.1, 0.9, 0.3, 0.2, 0.1],
    })
    r = recall_at_k(d, "score", k=1)
    # franja 1 no es inicio de hora y franja 4 no tiene criticas: solo cuenta la franja 0
    assert len(r) == 1
    f = r.iloc[0]
    assert (f["criticas"], f["aciertos"], f["posibles"]) == (2, 0, 1)
    r2 = recall_at_k(d, "score", k=2)
    # el top-2 por score es {a, b}: acierta b -> 1 de min(2, 2) = 2
    assert (r2.iloc[0]["aciertos"], r2.iloc[0]["posibles"]) == (1, 2)


def test_cortes_temporales_por_dia_con_hueco():
    dias = pd.date_range("2026-01-01", periods=10)
    fechas = pd.Series(np.repeat(dias.values, 2))  # 2 filas por dia
    cortes = cortes_temporales(fechas, n_splits=3, gap_dias=1)
    assert len(cortes) == 3
    f = pd.to_datetime(fechas).reset_index(drop=True)
    for tr, va in cortes:
        dtr, dva = set(f[tr]), set(f[va])
        assert dtr.isdisjoint(dva)                     # ningun dia partido
        assert max(dtr) < min(dva)                     # validacion posterior
        assert (min(dva) - max(dtr)).days >= 2         # hay un dia de hueco
        # dia completo: 2 filas por dia
        assert len(tr) == 2 * len(dtr) and len(va) == 2 * len(dva)


def test_separar_train_test_purga_y_sin_objetivo():
    df = pd.DataFrame({
        "fecha": pd.to_datetime(["2026-09-29", "2026-09-30", "2026-10-01", "2026-10-31", "2026-10-15"]),
        "y_salidas_prox_60m": [1.0, 2.0, 3.0, 4.0, np.nan],
    })
    train, test = separar_train_test(df)
    assert train["fecha"].dt.strftime("%Y-%m-%d").tolist() == ["2026-09-29"]  # 30-sep purgado
    assert test["fecha"].dt.strftime("%Y-%m-%d").tolist() == ["2026-10-01", "2026-10-31"]
    assert train["y_salidas_prox_60m"].notna().all() and test["y_salidas_prox_60m"].notna().all()
