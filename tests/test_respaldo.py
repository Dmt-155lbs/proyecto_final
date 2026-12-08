"""Respaldo (fallback) e interruptor: si el modelo no carga, responde la linea base."""
import os

from tests.conftest import FILA

TOKEN = {"X-Token": "token-de-prueba"}


def test_modelo_que_no_carga_usa_respaldo(cliente_nuevo, monkeypatch):
    monkeypatch.setenv("MODELO_FALLAR", "1")
    with cliente_nuevo() as c:
        s = c.get("/salud").json()
        assert s["estado"] == "degradado" and s["modelo_cargado"] is False
        d = c.post("/predecir", json=FILA).json()
        assert d["respaldo"] is True
        assert d["version_modelo"] == "respaldo-perfil-estacional"
        assert c.get("/modelo").json()["en_uso"] == "respaldo-perfil-estacional"


def test_respaldo_es_el_perfil_estacional(cliente_nuevo, monkeypatch):
    """La prediccion de respaldo es exactamente la linea base de negocio del PSet #3."""
    import joblib
    import pandas as pd
    from api.esquemas import EntradaPrediccion
    from api.modelo import RUTA_RESPALDO
    monkeypatch.setenv("MODELO_FALLAR", "1")
    perfil = joblib.load(RUTA_RESPALDO)
    esperado = float(perfil.predict(pd.DataFrame([EntradaPrediccion(**FILA).a_fila()]))[0])
    with cliente_nuevo() as c:
        d = c.post("/predecir", json=FILA).json()
    assert abs(d["salidas_previstas_60m"] - round(esperado, 4)) < 1e-6


def test_interruptor_por_endpoint(cliente_nuevo):
    with cliente_nuevo() as c:
        assert c.post("/predecir", json=FILA).json()["respaldo"] is False
        r = c.post("/respaldo", json={"activar": True, "motivo": "prueba"}, headers=TOKEN)
        assert r.status_code == 200
        assert c.post("/predecir", json=FILA).json()["respaldo"] is True
        assert c.get("/salud").json()["respaldo_forzado"] is True
        c.post("/respaldo", json={"activar": False}, headers=TOKEN)
        assert c.post("/predecir", json=FILA).json()["respaldo"] is False


def test_interruptor_exige_token(cliente_nuevo):
    with cliente_nuevo() as c:
        assert c.post("/respaldo", json={"activar": True}).status_code == 401
        assert c.post("/respaldo", json={"activar": True},
                      headers={"X-Token": "otro"}).status_code == 401


def test_interruptor_por_variable_de_entorno(cliente_nuevo, monkeypatch):
    monkeypatch.setenv("MODO_RESPALDO", "1")
    with cliente_nuevo() as c:
        assert c.post("/predecir", json=FILA).json()["respaldo"] is True
        alertas = [a["metrica"] for a in c.get("/metricas").json()["alertas"]]
        assert "respaldo_activo" in alertas
