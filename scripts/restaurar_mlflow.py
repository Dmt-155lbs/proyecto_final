"""Restaura el almacen de MLflow del PSet #3 (v2) en ./mlflow_data para un clon limpio.

El backend SQLite y los artefactos (~78 MB) no viven en git: se publican como
archivo adjunto de un release del repositorio. Asi el registry que sirve la API
es el MISMO del PSet #3 (champion = v1, run c9d52966980d491491e389ef3b7cf5fa).

    python scripts/restaurar_mlflow.py                 # descarga y extrae
    python scripts/restaurar_mlflow.py --archivo x.tgz # usa un .tgz local

Despues: docker compose up -d mlflow  ->  http://localhost:5000
"""
from __future__ import annotations

import argparse
import hashlib
import shutil
import tarfile
import tempfile
import urllib.request
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
DESTINO = RAIZ / "mlflow_data"
URL = ("https://github.com/Dmt-155lbs/proyecto_final/releases/download/"
       "mlflow-pset3-v2/mlflow_data.tgz")


def extraer(archivo: Path) -> None:
    with tarfile.open(archivo, "r:gz") as tar:
        for m in tar.getmembers():  # no permitir rutas que salgan del destino
            if m.name.startswith(("/", "..")) or ".." in Path(m.name).parts:
                raise SystemExit(f"ruta insegura en el archivo: {m.name}")
        tar.extractall(DESTINO, filter="data")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--archivo", help="mlflow_data.tgz ya descargado")
    ap.add_argument("--forzar", action="store_true", help="reemplaza ./mlflow_data si existe")
    a = ap.parse_args()
    if (DESTINO / "mlflow-db" / "mlflow.db").exists() and not a.forzar:
        raise SystemExit(f"{DESTINO} ya existe (usa --forzar para reemplazarlo)")
    if a.forzar and DESTINO.exists():
        shutil.rmtree(DESTINO)
    DESTINO.mkdir(exist_ok=True)
    if a.archivo:
        extraer(Path(a.archivo))
    else:
        with tempfile.TemporaryDirectory() as d:
            f = Path(d) / "mlflow_data.tgz"
            print(f"descargando {URL} ...")
            urllib.request.urlretrieve(URL, f)
            print("sha256:", hashlib.sha256(f.read_bytes()).hexdigest())
            extraer(f)
    print("listo:", sorted(p.name for p in DESTINO.iterdir()))


if __name__ == "__main__":
    main()
