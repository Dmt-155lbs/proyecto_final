"""Puntua un lote llamando a la API (patron batch: cada 15 min, toda la red).

Lee el lote de ECOBICI.PRODUCCION.LOTES_ENTRADA, lo envia a POST /predecir_lote
en solicitudes de BLOQUE filas (una franja de 15 min de toda la red = 682 filas;
se envian varias franjas por solicitud para no tardar horas en la simulacion) y
revisa /salud antes y despues. La API registra cada prediccion en PREDICCIONES
y cada solicitud en SOLICITUDES con el id del lote (cabecera X-Lote-Id).

    python scripts/produccion/predecir_lote.py --lote L01 [--api http://api:8000]
"""
import argparse
import json
import os
import sys
import time
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(RAIZ))

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import requests  # noqa: E402

from src.datos import consulta_en  # noqa: E402

ENTERAS = ["franja_key", "hora", "dia_semana", "es_fin_de_semana", "es_feriado",
           "es_dia_laboral", "es_hora_pico", "es_estacion_doble"]


def filas_json(df: pd.DataFrame) -> list[dict]:
    d = df.drop(columns=["lote_id", "deriva_inducida"], errors="ignore").copy()
    d["fecha"] = pd.to_datetime(d["fecha"]).dt.strftime("%Y-%m-%d")
    for c in ENTERAS:
        d[c] = d[c].astype(int)
    d["bicis_disponibles"] = d["bicis_disponibles"].astype("Int64")
    d = d.astype(object).where(d.notna(), None)
    return d.to_dict("records")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lote", required=True)
    ap.add_argument("--api", default=os.environ.get("API_URL", "http://api:8000"))
    ap.add_argument("--bloque", type=int, default=682 * 8)   # 8 franjas = 2 horas
    a = ap.parse_args()
    cab = {"X-Lote-Id": a.lote}

    df = consulta_en(f"SELECT * FROM LOTES_ENTRADA WHERE lote_id = '{a.lote}' "
                     "ORDER BY fecha, franja_key, estacion_codigo")
    if df.empty:
        raise SystemExit(f"el lote {a.lote} no existe en LOTES_ENTRADA")
    salud0 = requests.get(f"{a.api}/salud", headers=cab, timeout=30).json()
    modelo = requests.get(f"{a.api}/modelo", headers=cab, timeout=30).json()
    print(f"lote {a.lote}: {len(df):,} filas | modelo v{modelo['version']} ({modelo['en_uso']})")

    filas = filas_json(df)
    t0, lat, n_err, resp, rechazadas = time.time(), [], 0, [], []
    for i in range(0, len(filas), a.bloque):
        bloque = filas[i:i + a.bloque]
        for intento in range(4):
            r = requests.post(f"{a.api}/predecir_lote", json={"lote_id": a.lote, "filas": bloque},
                              headers=cab, timeout=300)
            if r.status_code == 422:
                # una fila invalida rechaza la solicitud entera: se separan las filas
                # rechazadas (cuentan como calidad de datos) y se reenvia el resto
                malas = {int(e["campo"].split(".")[1]) for e in r.json()["detalle"]
                         if e["campo"].startswith("filas.")}
                if not malas:
                    break
                rechazadas.extend(bloque[j] for j in malas)
                bloque = [f for j, f in enumerate(bloque) if j not in malas]
                continue
            if r.status_code < 500:
                break
            n_err += 1
            time.sleep(2 ** intento)
        r.raise_for_status()
        d = r.json()
        lat.append(d["latencia_ms"])
        resp.append((d["version_modelo"], d["respaldo"], d["n"]))
    salud1 = requests.get(f"{a.api}/salud", headers=cab, timeout=30).json()
    # la API registra en Snowflake de forma asincrona: se espera a que vacie su
    # cola para que el monitoreo (paso siguiente) lea el lote completo
    for _ in range(60):
        pend = requests.get(f"{a.api}/metricas", timeout=30).json().get("filas_pendientes", {})
        if not pend.get("PREDICCIONES"):
            time.sleep(10)  # un ciclo mas para las SOLICITUDES del lote
            break
        time.sleep(5)
    else:
        raise RuntimeError(f"la API no termino de registrar el lote: {pend}")
    vers = pd.DataFrame(resp, columns=["version", "respaldo", "n"]).groupby(["version", "respaldo"])["n"].sum()
    resumen = {"lote": a.lote, "filas": len(filas), "solicitudes": len(lat), "reintentos_5xx": n_err, "filas_rechazadas_422": len(rechazadas),
               "segundos": round(time.time() - t0, 1),
               "latencia_p50_ms": float(np.percentile(lat, 50)),
               "latencia_p95_ms": float(np.percentile(lat, 95)),
               "salud_antes": salud0["estado"], "salud_despues": salud1["estado"],
               "versiones": {f"{v}{' (respaldo)' if r else ''}": int(n) for (v, r), n in vers.items()}}
    print(json.dumps(resumen, indent=1))
    # salida para Kestra (outputs.<task>.vars)
    print("::" + json.dumps({"outputs": {"filas": len(filas), "version": modelo["version"]}}) + "::")


if __name__ == "__main__":
    main()
