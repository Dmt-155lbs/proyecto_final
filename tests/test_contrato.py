"""Contrato de la API: entradas validas -> 200 con el esquema; invalidas -> 422 con el campo."""
from tests.conftest import FILA

CLAVES = {"id_prediccion", "estacion_codigo", "fecha", "franja_key", "salidas_previstas_60m",
          "decision", "bicis_a_reponer", "inventario_proyectado", "version_modelo", "respaldo",
          "latencia_ms"}


def test_entrada_valida_devuelve_200_y_esquema(cliente, fila):
    r = cliente.post("/predecir", json=fila)
    assert r.status_code == 200, r.text
    d = r.json()
    assert set(d) == CLAVES
    assert d["salidas_previstas_60m"] >= 0
    assert d["decision"] in {"reponer", "sin_accion", "sin_inventario"}
    assert d["respaldo"] is False
    assert d["version_modelo"] is not None


def test_campo_faltante_422(cliente, fila):
    del fila["salidas_ultima_hora"]
    r = cliente.post("/predecir", json=fila)
    assert r.status_code == 422
    assert "salidas_ultima_hora" in r.json()["campos"]


def test_tipo_incorrecto_422(cliente, fila):
    fila["salidas"] = "muchas"
    r = cliente.post("/predecir", json=fila)
    assert r.status_code == 422
    assert "salidas" in r.json()["campos"]


def test_categoria_desconocida_422(cliente, fila):
    fila["periodo_del_dia"] = "Amanecer"
    r = cliente.post("/predecir", json=fila)
    assert r.status_code == 422
    assert "periodo_del_dia" in r.json()["campos"]


def test_fuera_de_rango_422(cliente, fila):
    fila["franja_key"] = 96          # solo hay 96 franjas: 0..95
    r = cliente.post("/predecir", json=fila)
    assert r.status_code == 422
    assert "franja_key" in r.json()["campos"]


def test_incoherencia_hora_franja_422(cliente, fila):
    fila["hora"] = 9                 # franja 32 = 08:00
    r = cliente.post("/predecir", json=fila)
    assert r.status_code == 422
    assert "franja_key" in r.text


def test_campo_extra_422(cliente, fila):
    fila["y_salidas_prox_60m"] = 4   # el objetivo nunca debe entrar al servicio (fuga)
    r = cliente.post("/predecir", json=fila)
    assert r.status_code == 422


def test_lote_valido(cliente, fila):
    otra = dict(fila, estacion_codigo="002", bicis_disponibles=None)
    r = cliente.post("/predecir_lote", json={"lote_id": "prueba", "filas": [fila, otra]})
    assert r.status_code == 200, r.text
    d = r.json()
    assert d["n"] == 2 and len(d["predicciones"]) == 2
    assert d["predicciones"][1]["decision"] == "sin_inventario"


def test_salud_y_modelo(cliente, metricas_registradas):
    s = cliente.get("/salud").json()
    assert s["estado"] == "ok" and s["modelo_cargado"] is True
    m = cliente.get("/modelo").json()
    assert set(m) >= {"nombre", "version", "alias", "run_id"}
    # la version servida es la elegida en el PSet #3
    assert m["run_id"] == metricas_registradas["run_id"]


def test_metricas_registran_errores(cliente, fila):
    cliente.post("/predecir", json=dict(fila, tamano="Gigante"))
    m = cliente.get("/metricas").json()
    assert m["tasa_4xx"] > 0
    assert m["latencia_p50_ms"] is not None and m["disponibilidad"] <= 1
