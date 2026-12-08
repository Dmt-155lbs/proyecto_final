"""Servicio de prediccion de Ecobici (FastAPI).

    GET  /salud          estado del servicio y si el modelo cargo
    GET  /modelo         nombre, version, alias y run_id del modelo en uso
    POST /predecir       una fila -> prediccion + accion (reponer / sin_accion)
    POST /predecir_lote  hasta 20 000 filas (lo usa el flujo batch de Kestra)
    GET  /metricas       latencia p50/p95, errores, disponibilidad y alertas del servicio
    POST /respaldo       interruptor de respaldo (requiere X-Token)
    POST /recargar       relee el alias en MLflow ya mismo (requiere X-Token)

Correr local:  uvicorn api.main:app --port 8000   (desde la raiz del repo)
"""
from __future__ import annotations

import logging
import os
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Optional

import numpy as np
import pandas as pd
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from api.decision import decidir
from api.esquemas import EntradaPrediccion, LoteEntrada, Prediccion, RespuestaLote
from api.modelo import GestorModelo
from api.registro import Registro

logging.basicConfig(level=os.environ.get("LOG_NIVEL", "INFO"),
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("api")

TOKEN_ADMIN = os.environ.get("ADMIN_TOKEN", "")

# Alertas del propio servicio (ver docs/despliegue.md). Ventana: ultimas 2000 solicitudes.
UMBRALES_SERVICIO = {
    "latencia_p95_ms_predecir": 300.0,   # una fila; el batch de 15 min tiene margen de minutos
    "tasa_5xx": 0.01,
    "tasa_4xx": 0.05,
    "fraccion_estaciones_no_vistas": 0.01,
}


@asynccontextmanager
async def vida(app: FastAPI):
    app.state.gestor = GestorModelo()
    app.state.gestor.cargar()
    app.state.gestor.iniciar_vigilancia()
    app.state.registro = Registro()
    app.state.registro.iniciar()
    app.state.no_vistas = {"total": 0, "no_vistas": 0}
    yield
    app.state.gestor.detener()
    app.state.registro.detener()


app = FastAPI(title="Ecobici - prediccion de salidas a 60 min", version="1.0.0", lifespan=vida)


# ------------------------------------------------------------ middleware
@app.middleware("http")
async def medir(request: Request, call_next):
    t0 = time.perf_counter()
    codigo = 500
    try:
        respuesta = await call_next(request)
        codigo = respuesta.status_code
        return respuesta
    finally:
        reg = getattr(request.app.state, "registro", None)
        if reg is not None and request.url.path not in ("/metricas",):
            reg.solicitud({
                "ts": datetime.now(timezone.utc).replace(tzinfo=None),
                "endpoint": request.url.path,
                "metodo": request.method,
                "codigo": int(codigo),
                "latencia_ms": round((time.perf_counter() - t0) * 1000, 3),
                "lote_id": request.headers.get("X-Lote-Id"),
            })


@app.exception_handler(RequestValidationError)
async def entrada_invalida(request: Request, exc: RequestValidationError):
    errores = [{"campo": ".".join(str(p) for p in e["loc"] if p != "body"),
                "mensaje": e["msg"], "tipo": e["type"]} for e in exc.errors()]
    return JSONResponse(status_code=422, content={
        "error": "entrada_invalida",
        "campos": sorted({e["campo"] for e in errores}),
        "detalle": errores[:50],
    })


# ------------------------------------------------------------ utilidades
def _verificar_token(x_token: Optional[str]) -> None:
    if not TOKEN_ADMIN:
        raise HTTPException(503, "ADMIN_TOKEN no configurado: endpoint deshabilitado")
    if x_token != TOKEN_ADMIN:
        raise HTTPException(401, "token invalido")


def _predecir(filas: list[EntradaPrediccion], lote_id: Optional[str], app_) -> tuple[list[Prediccion], dict]:
    t0 = time.perf_counter()
    gestor: GestorModelo = app_.state.gestor
    X = pd.DataFrame([f.a_fila() for f in filas])
    yhat, respaldo, version = gestor.predecir(X)
    latencia = (time.perf_counter() - t0) * 1000
    est = gestor.estado

    vistas = est.estaciones_vistas
    if vistas:
        nv = sum(1 for f in filas if f.estacion_codigo not in vistas)
        app_.state.no_vistas["total"] += len(filas)
        app_.state.no_vistas["no_vistas"] += nv

    ahora = datetime.now(timezone.utc).replace(tzinfo=None)
    preds, registro = [], []
    entradas_json = X.assign(bicis_disponibles=[f.bicis_disponibles for f in filas]) \
        .to_json(orient="records", lines=True).splitlines()
    for f, y, ej in zip(filas, yhat, entradas_json):
        dec, cant, proy = decidir(y, f.bicis_disponibles, f.capacidad_actual)
        pid = uuid.uuid4().hex
        preds.append(Prediccion(
            id_prediccion=pid, estacion_codigo=f.estacion_codigo, fecha=f.fecha,
            franja_key=f.franja_key, salidas_previstas_60m=round(float(y), 4), decision=dec,
            bicis_a_reponer=cant, inventario_proyectado=proy, version_modelo=version,
            respaldo=respaldo))
        registro.append((pid, f.estacion_codigo, f.fecha, f.franja_key, ej, float(y), dec, cant))

    df = pd.DataFrame(registro, columns=["id_prediccion", "estacion_codigo", "fecha", "franja_key",
                                         "entradas", "prediccion", "decision", "bicis_a_reponer"])
    df.insert(1, "ts_prediccion", ahora)
    df.insert(2, "lote_id", lote_id)
    df["modelo_nombre"] = est.nombre
    df["modelo_version"] = version
    df["modelo_alias"] = None if respaldo else est.alias
    df["run_id"] = None if respaldo else est.run_id
    df["respaldo"] = bool(respaldo)
    df["latencia_ms"] = round(latencia, 3)
    df["n_solicitud"] = len(filas)
    app_.state.registro.prediccion(df)
    return preds, {"version": version, "respaldo": respaldo, "latencia_ms": round(latencia, 3)}


# ------------------------------------------------------------- endpoints
@app.get("/salud")
def salud(request: Request):
    est = request.app.state.gestor.estado
    sano = est.modelo is not None and not est.respaldo_forzado
    return {
        "estado": "ok" if sano else ("degradado" if est.respaldo is not None else "caido"),
        "modelo_cargado": est.modelo is not None,
        "respaldo_activo": est.usa_respaldo,
        "respaldo_forzado": est.respaldo_forzado,
        "respaldo_disponible": est.respaldo is not None,
        "error_carga": est.error,
    }


@app.get("/modelo")
def modelo(request: Request):
    est = request.app.state.gestor.estado
    return {
        "nombre": est.nombre, "version": est.version, "alias": est.alias,
        "run_id": est.run_id, "uri": est.uri,
        "cargado_en": (datetime.fromtimestamp(est.cargado_en, timezone.utc).isoformat()
                       if est.cargado_en else None),
        "en_uso": "respaldo-perfil-estacional" if est.usa_respaldo else "modelo",
    }


@app.post("/predecir")
def predecir(entrada: EntradaPrediccion, request: Request):
    preds, info = _predecir([entrada], None, request.app)
    return {**preds[0].model_dump(mode="json"), "latencia_ms": info["latencia_ms"]}


@app.post("/predecir_lote", response_model=RespuestaLote)
def predecir_lote(lote: LoteEntrada, request: Request):
    preds, info = _predecir(lote.filas, lote.lote_id, request.app)
    return RespuestaLote(lote_id=lote.lote_id, n=len(preds), version_modelo=info["version"],
                         respaldo=info["respaldo"], latencia_ms=info["latencia_ms"],
                         predicciones=preds)


@app.get("/metricas")
def metricas(request: Request):
    reg: Registro = request.app.state.registro
    m = reg.metricas()
    s = [x for x in reg.solicitudes if x["endpoint"] == "/predecir"]
    lat1 = np.array([x["latencia_ms"] for x in s if x["codigo"] < 400])
    m["latencia_p95_ms_predecir"] = float(np.percentile(lat1, 95)) if len(lat1) else None
    nv = request.app.state.no_vistas
    m["fraccion_estaciones_no_vistas"] = nv["no_vistas"] / nv["total"] if nv["total"] else 0.0
    est = request.app.state.gestor.estado
    m["respaldo_activo"] = est.usa_respaldo
    alertas = [{"metrica": k, "valor": m[k], "umbral": u}
               for k, u in UMBRALES_SERVICIO.items() if m.get(k) is not None and m[k] > u]
    if est.usa_respaldo:
        alertas.append({"metrica": "respaldo_activo", "valor": True, "umbral": False})
    for a in alertas:
        log.warning("ALERTA servicio: %s = %s (umbral %s)", a["metrica"], a["valor"], a["umbral"])
    m["alertas"] = alertas
    return m


class Interruptor(BaseModel):
    activar: bool
    motivo: str = ""


@app.post("/respaldo")
def respaldo(cambio: Interruptor, request: Request, x_token: Optional[str] = Header(None)):
    _verificar_token(x_token)
    est = request.app.state.gestor.estado
    est.respaldo_forzado = cambio.activar
    log.warning("interruptor de respaldo -> %s (%s)", cambio.activar, cambio.motivo)
    return {"respaldo_forzado": est.respaldo_forzado, "motivo": cambio.motivo}


@app.post("/recargar")
def recargar(request: Request, x_token: Optional[str] = Header(None)):
    _verificar_token(x_token)
    g = request.app.state.gestor
    ok = g.cargar()
    return {"cargado": ok, "version": g.estado.version, "run_id": g.estado.run_id,
            "error": g.estado.error}
