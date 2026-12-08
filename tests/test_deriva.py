"""Pruebas de monitoreo/deriva.py con distribuciones escritas a mano."""
import numpy as np
import pandas as pd
import pytest

from monitoreo.deriva import (calidad_de_datos, chi2, deriva_de_datos, diagnostico, ks, psi,
                              psi_categorica)

REF = np.linspace(1, 100, 1000)  # distribucion uniforme determinista


def test_psi_distribuciones_identicas_es_cero():
    assert psi(REF, REF.copy()) == pytest.approx(0.0, abs=1e-9)


def test_psi_desplazamiento_grande_supera_umbral_de_alerta():
    assert psi(REF, REF + 100) > 0.25


def test_psi_desplazamiento_pequeno_es_moderado():
    """Un corrimiento de 5 % del rango: PSI positivo pero bajo la alerta."""
    v = psi(REF, REF + 5)
    assert 0.0 < v < 0.25


def test_psi_con_muchos_ceros_es_finito():
    """Conteos con 70 % de ceros: el 0 va en su propia cubeta y no hay inf/nan."""
    ref = np.array([0] * 70 + [1] * 10 + [2] * 10 + [3] * 5 + [4] * 5, dtype=float)
    act_igual = ref.copy()
    act_mas = np.array([0] * 40 + [1] * 20 + [2] * 20 + [3] * 10 + [4] * 10, dtype=float)
    assert psi(ref, act_igual) == pytest.approx(0.0, abs=1e-9)
    v = psi(ref, act_mas)
    assert np.isfinite(v) and v > 0.25
    # con todo el lote en cero tambien es finito (EPS evita log(0))
    assert np.isfinite(psi(ref, np.zeros(50)))


def test_psi_ignora_nan_y_lote_vacio():
    assert psi(REF, np.array([np.nan, np.nan])) != psi(REF, np.array([np.nan, np.nan]))  # nan
    assert psi(REF, np.concatenate([REF, [np.nan]])) == pytest.approx(0.0, abs=1e-9)


def test_psi_categorica_igual_y_distinta():
    ref = ["a"] * 50 + ["b"] * 50
    assert psi_categorica(ref, list(ref)) == pytest.approx(0.0, abs=1e-12)
    assert psi_categorica(ref, ["a"] * 95 + ["b"] * 5) > 0.25
    # categoria nueva: no truena, valor finito y positivo
    v = psi_categorica(ref, ["a"] * 50 + ["c"] * 50)
    assert np.isfinite(v) and v > 0.25


def test_chi2_v_de_cramer_en_rango():
    ref = ["a"] * 50 + ["b"] * 50
    _, _, v_igual = chi2(ref, list(ref))
    assert v_igual == pytest.approx(0.0, abs=1e-9)
    _, p, v = chi2(ref, ["a"] * 100)
    assert 0.0 <= v <= 1.0 and v > 0.3 and p < 0.05
    # una sola categoria en ambos lados
    assert chi2(["a"] * 5, ["a"] * 5) == (0.0, 1.0, 0.0)


def test_ks_identicos_y_separados():
    d, p = ks(REF, REF.copy())
    assert d == 0.0 and p == pytest.approx(1.0)
    d2, _ = ks(REF, REF + 1000)
    assert d2 == pytest.approx(1.0)


@pytest.mark.parametrize("entradas,cae,diag", [
    (False, False, "estable"),
    (True, False, "deriva de datos sin impacto"),
    (True, True, "deriva de datos con impacto"),
    (False, True, "deriva conceptual"),
])
def test_diagnostico_cuatro_casos(entradas, cae, diag):
    d, accion = diagnostico(entradas, cae)
    assert d == diag and accion
    if diag == "estable":
        assert accion == "ninguna"
    if diag == "deriva de datos sin impacto":
        assert "NO reentrenar" in accion


def test_calidad_de_datos_a_mano():
    lote = pd.DataFrame({
        "estacion_codigo": ["A", "B", "Z", "Z"],
        "salidas": [1.0, np.nan, 3.0, 100.0],
        "latitud": [19.4, 19.4, np.nan, np.nan],
    })
    q = calidad_de_datos(lote, {"A", "B"}, {"salidas": (0, 50)})
    assert q["faltantes_pct__salidas"] == pytest.approx(25.0)
    assert q["faltantes_pct__latitud"] == pytest.approx(50.0)
    assert q["fuera_de_rango_pct__salidas"] == pytest.approx(25.0)  # solo el 100
    assert q["estaciones_no_vistas_pct"] == pytest.approx(50.0)
    assert q["estaciones_no_vistas_n"] == 1


def test_deriva_de_datos_calendario_no_alerta_y_flujo_si():
    ref = pd.DataFrame({"salidas": np.linspace(1, 100, 500),
                        "hora": np.tile(np.arange(24), 21)[:500].astype(float)})
    lote = pd.DataFrame({"salidas": np.linspace(1, 100, 500) + 100,  # corrimiento enorme
                         "hora": np.full(500, 3.0)})                  # un solo valor: PSI enorme
    r = deriva_de_datos(ref, lote).set_index("feature")
    assert r.loc["hora", "rol"] == "calendario"
    assert r.loc["hora", "psi"] > 0.25
    assert not r.loc["hora", "alerta"] and not r.loc["hora", "advertencia"]
    assert r.loc["salidas", "rol"] == "alerta"
    assert r.loc["salidas", "alerta"]
