"""Pruebas de src/lotes.py: lotes de la simulacion y deriva inducida (datos a mano)."""
import numpy as np
import pandas as pd
import pytest

from src.lotes import LOTES, a_entrada, inducir_deriva, lote_de_fecha
from src.pipeline import columnas_entrada


def test_diez_lotes_contiguos_sin_traslape_que_cubren_noviembre():
    assert [l.id for l in LOTES] == [f"L{i:02d}" for i in range(1, 11)]
    assert LOTES[0].inicio == "2026-11-01" and LOTES[-1].fin == "2026-11-30"
    for l in LOTES:
        assert (pd.Timestamp(l.fin) - pd.Timestamp(l.inicio)).days == 2  # 3 dias
    for a, b in zip(LOTES, LOTES[1:]):
        assert pd.Timestamp(b.inicio) - pd.Timestamp(a.fin) == pd.Timedelta(days=1)


def test_deriva_solo_en_l07_a_l10():
    assert [l.id for l in LOTES if l.deriva] == ["L07", "L08", "L09", "L10"]
    assert LOTES[5].fin == "2026-11-18" and LOTES[6].inicio == "2026-11-19"


def test_lote_de_fecha_en_los_bordes():
    assert lote_de_fecha("2026-11-01") == "L01"
    assert lote_de_fecha("2026-11-03") == "L01"
    assert lote_de_fecha("2026-11-04") == "L02"
    assert lote_de_fecha("2026-11-19") == "L07"
    assert lote_de_fecha("2026-11-30") == "L10"
    assert lote_de_fecha("2026-10-31") is None
    assert lote_de_fecha("2026-12-01") is None


def _filas():
    fechas = ["2026-11-18", "2026-11-19", "2026-11-20", "2026-11-25", "2026-11-26"]
    return pd.DataFrame({
        "fecha": fechas,
        "salidas": [3.0, 3.0, 1.0, 0.0, np.nan],
        "llegadas": [3.0] * 5,
        "y_salidas_prox_60m": [3.0, 3.0, 1.0, 0.0, 3.0],
        "salidas_mismo_momento_ayer": [3.0] * 5,
        "salidas_mismo_momento_semana_pasada": [3.0] * 5,
    })


def test_inducir_deriva_formula_y_fecha_de_inicio():
    out = inducir_deriva(_filas())
    # antes del 19-nov nada cambia
    assert out.loc[0, "salidas"] == 3.0 and out.loc[0, "y_salidas_prox_60m"] == 3.0
    # floor(1.5 * x + 0.5): 3 -> 5, 1 -> 2, 0 -> 0
    assert out.loc[1, "salidas"] == 5.0
    assert out.loc[2, "salidas"] == 2.0
    assert out.loc[3, "salidas"] == 0.0
    assert out.loc[1, "y_salidas_prox_60m"] == 5.0
    # los NaN se conservan
    assert np.isnan(out.loc[4, "salidas"])
    assert out["deriva_inducida"].tolist() == [False, True, True, True, True]


def test_inducir_deriva_respeta_calendario_de_ayer_y_semana_pasada():
    out = inducir_deriva(_filas())
    # "ayer": desde el 20-nov
    assert out["salidas_mismo_momento_ayer"].tolist() == [3.0, 3.0, 5.0, 5.0, 5.0]
    # "semana pasada": desde el 26-nov
    assert out["salidas_mismo_momento_semana_pasada"].tolist() == [3.0, 3.0, 3.0, 3.0, 5.0]


def test_inducir_deriva_no_toca_llegadas_ni_la_entrada():
    original = _filas()
    copia = original.copy()
    out = inducir_deriva(original)
    assert out["llegadas"].tolist() == [3.0] * 5
    pd.testing.assert_frame_equal(original, copia)  # no modifica el DataFrame de entrada


def test_a_entrada_columnas_y_tipos():
    cols = columnas_entrada()
    fila = {c: 1.0 for c in cols}
    fila.update({"estacion_codigo": 7, "fecha": pd.Timestamp("2026-11-18"),
                 "periodo_del_dia": "Manana", "tamano": "Grande (35+)"})
    df = pd.DataFrame([fila, fila])
    df["estacion_codigo"] = df["estacion_codigo"].astype("category")
    df["extra_no_pedida"] = 0  # una columna ajena debe descartarse
    X = a_entrada(df)
    assert list(X.columns) == cols
    assert X["fecha"].tolist() == ["2026-11-18", "2026-11-18"]
    assert X["estacion_codigo"].tolist() == ["7", "7"]
    assert X["tamano"].tolist() == ["Grande (35+)"] * 2
