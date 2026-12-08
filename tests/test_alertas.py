"""Pruebas de monitoreo/alertas.py con umbrales explicitos (sin umbrales.json)."""
import pandas as pd
import pytest

from monitoreo.alertas import catalogo, evaluar

U = {"psi_alerta": 0.25, "psi_advertencia": 0.10, "mae_cv_media": 1.757, "mae_cv_std": 0.026,
     "mae_cv_umbral": 1.809, "costo_lote_umbral": 2.88, "lotes_consecutivos": 2,
     "faltantes_pct": 5.0, "no_vistas_pct": 2.0, "latencia_p95_ms_por_1000": 500.0,
     "tasa_5xx": 0.01, "disponibilidad": 0.99}

DERIVA_LIMPIA = pd.DataFrame([{"feature": "salidas", "psi": 0.02, "alerta": False, "advertencia": False}])
HIST_VACIO = pd.DataFrame({"lote_id": [], "costo_modelo": [], "costo_linea_base": []})


def _m(**extra):
    m = {"mae": 1.70, "costo_modelo": 2.40, "costo_linea_base": 3.00,
         "latencia_p95_ms_por_1000": 100.0, "tasa_5xx": 0.0, "disponibilidad": 1.0,
         "estaciones_no_vistas_pct": 0.0, "faltantes_pct__salidas": 0.0}
    m.update(extra)
    return m


def _hist(*pares):
    return pd.DataFrame([{"lote_id": f"L{i + 1:02d}", "costo_modelo": c, "costo_linea_base": b}
                         for i, (c, b) in enumerate(pares)])


def _ids(alertas):
    return {a["alerta_id"] for a in alertas}


def test_lote_limpio_no_dispara_alertas():
    assert evaluar("L01", _m(), DERIVA_LIMPIA, HIST_VACIO, U) == []


def test_psi_alto_y_advertencia_por_feature():
    deriva = pd.DataFrame([
        {"feature": "salidas", "psi": 0.60, "alerta": True, "advertencia": False},
        {"feature": "llegadas", "psi": 0.15, "alerta": False, "advertencia": True},
    ])
    out = evaluar("L07", _m(), deriva, HIST_VACIO, U)
    alto = [a for a in out if a["alerta_id"] == "psi_alto"]
    adv = [a for a in out if a["alerta_id"] == "psi_advertencia"]
    assert len(alto) == 1 and alto[0]["feature"] == "salidas" and alto[0]["valor"] == pytest.approx(0.60)
    assert len(adv) == 1 and adv[0]["feature"] == "llegadas"
    # la deriva sola no dispara reentrenamiento
    assert not any(a["dispara_reentrenamiento"] for a in out)


def test_costo_sobre_umbral_necesita_lotes_consecutivos():
    m = _m(costo_modelo=3.0, costo_linea_base=4.0)
    # solo el lote actual: no basta
    assert "costo_sobre_umbral" not in _ids(evaluar("L08", m, DERIVA_LIMPIA, HIST_VACIO, U))
    # el lote anterior estaba bajo el umbral: no dispara
    assert "costo_sobre_umbral" not in _ids(
        evaluar("L08", m, DERIVA_LIMPIA, _hist((2.5, 4.0)), U))
    # el lote anterior tambien sobre 2.88: dispara y pide reentrenar
    out = evaluar("L08", m, DERIVA_LIMPIA, _hist((3.1, 4.0)), U)
    a = [x for x in out if x["alerta_id"] == "costo_sobre_umbral"]
    assert len(a) == 1 and a[0]["dispara_reentrenamiento"] is True


def test_peor_que_linea_base_necesita_dos_lotes():
    m = _m(costo_modelo=3.5, costo_linea_base=3.0)  # el modelo es peor que la linea base
    assert "peor_que_linea_base" not in _ids(evaluar("L08", m, DERIVA_LIMPIA, HIST_VACIO, U))
    assert "peor_que_linea_base" not in _ids(
        evaluar("L08", m, DERIVA_LIMPIA, _hist((2.0, 3.0)), U))  # el previo era mejor
    out = evaluar("L08", m, DERIVA_LIMPIA, _hist((3.2, 3.0)), U)
    a = [x for x in out if x["alerta_id"] == "peor_que_linea_base"]
    assert len(a) == 1 and a[0]["valor"] == pytest.approx(0.5)
    assert a[0]["severidad"] == "Critica"


def test_mae_sobre_cv_solo_si_hay_mae():
    assert "mae_sobre_cv" in _ids(evaluar("L02", _m(mae=1.95), DERIVA_LIMPIA, HIST_VACIO, U))
    assert "mae_sobre_cv" not in _ids(evaluar("L02", _m(mae=1.80), DERIVA_LIMPIA, HIST_VACIO, U))
    # sin target todavia: no hay metricas de desempeno
    m = _m()
    m["mae"] = None
    assert evaluar("L02", m, DERIVA_LIMPIA, HIST_VACIO, U) == []


def test_alertas_de_sistema_y_calidad():
    m = _m(tasa_5xx=0.05, disponibilidad=0.90, latencia_p95_ms_por_1000=900.0,
           estaciones_no_vistas_pct=10.0)
    m["faltantes_pct__salidas"] = 12.0
    ids = _ids(evaluar("L03", m, DERIVA_LIMPIA, HIST_VACIO, U))
    assert {"errores_5xx", "disponibilidad", "latencia_p95", "estaciones_no_vistas",
            "faltantes"} <= ids
    # en el umbral exacto no dispara (la regla es estrictamente mayor / menor)
    ok = _m(tasa_5xx=0.01, disponibilidad=0.99)
    assert not {"errores_5xx", "disponibilidad"} & _ids(
        evaluar("L03", ok, DERIVA_LIMPIA, HIST_VACIO, U))


def test_catalogo_tiene_plantilla_completa():
    cat = catalogo(U)
    assert len(cat) == 10
    assert len({a.id for a in cat}) == len(cat)
    for a in cat:
        for campo in ("metrica", "umbral", "ventana", "severidad", "destinatario", "accion"):
            assert getattr(a, campo).strip(), f"{a.id}.{campo} vacio"
    # solo el costo sostenido dispara el reentrenamiento
    assert [a.id for a in cat if a.dispara_reentrenamiento] == ["costo_sobre_umbral"]
