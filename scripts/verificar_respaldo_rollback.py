"""Verificacion operativa del interruptor de respaldo y del rollback por alias.

Con el stack arriba (docker compose up -d), desde la raiz del repo:

    python scripts/verificar_respaldo_rollback.py respaldo
    python scripts/verificar_respaldo_rollback.py rollback --a 3

respaldo  enciende el interruptor (POST /respaldo con X-Token), muestra que la
          misma fila ahora la responde la linea base (perfil estacional) y lo apaga.
rollback  mueve el alias champion a la version --a, fuerza la recarga de la API
          (POST /recargar) y muestra la version servida; luego regresa al champion
          original. Ninguno de los dos reconstruye ni reinicia la imagen.

El token se lee de ADMIN_TOKEN (entorno o .env) y nunca se imprime.
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

import requests

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))

API = os.environ.get("API_URL", "http://localhost:8000")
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


def _token() -> str:
    if "ADMIN_TOKEN" not in os.environ:
        from dotenv import load_dotenv
        load_dotenv(RAIZ / ".env")
    t = os.environ.get("ADMIN_TOKEN")
    if not t:
        raise SystemExit("falta ADMIN_TOKEN en el entorno o en .env")
    return t


def _predecir(titulo: str) -> None:
    r = requests.post(f"{API}/predecir", json=FILA, timeout=30)
    r.raise_for_status()
    d = r.json()
    print(f"  {titulo:<22} salidas_60m={d['salidas_previstas_60m']:.2f}  decision={d['decision']}  "
          f"respaldo={d['respaldo']}  version={d['version_modelo']}")


def verificar_respaldo() -> None:
    cab = {"X-Token": _token()}
    print("1) normal");  _predecir("modelo")
    print("2) sin token -> se rechaza")
    print("  ", requests.post(f"{API}/respaldo", json={"activar": True, "motivo": "verificacion sin token"},
                              timeout=30).status_code)
    print("3) interruptor ON")
    requests.post(f"{API}/respaldo", json={"activar": True, "motivo": "verificacion del respaldo"},
                  headers=cab, timeout=30).raise_for_status()
    print("  ", requests.get(f"{API}/salud", timeout=30).json())
    _predecir("con respaldo")
    print("4) interruptor OFF")
    requests.post(f"{API}/respaldo", json={"activar": False, "motivo": "fin de la verificacion"},
                  headers=cab, timeout=30).raise_for_status()
    _predecir("modelo de nuevo")


def verificar_rollback(a_version: str) -> None:
    os.environ.setdefault("MLFLOW_TRACKING_URI", "http://localhost:5000")
    from mlflow import MlflowClient
    cli = MlflowClient()
    cab = {"X-Token": _token()}
    original = cli.get_model_version_by_alias("ecobici-modelo", "champion").version
    print(f"1) champion actual: v{original}");  _predecir("antes")
    print(f"2) rollback: alias champion -> v{a_version}")
    cli.set_registered_model_alias("ecobici-modelo", "champion", a_version)
    print("  ", requests.post(f"{API}/recargar", headers=cab, timeout=120).json())
    _predecir("despues del rollback")
    print(f"3) se regresa el alias a v{original}")
    cli.set_registered_model_alias("ecobici-modelo", "champion", original)
    print("  ", requests.post(f"{API}/recargar", headers=cab, timeout=120).json())
    _predecir("restaurado")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("prueba", choices=["respaldo", "rollback"])
    ap.add_argument("--a", default="3", help="version a la que se hace rollback")
    a = ap.parse_args()
    verificar_respaldo() if a.prueba == "respaldo" else verificar_rollback(a.a)
