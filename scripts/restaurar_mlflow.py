"""Restaura el almacen de MLflow en ./mlflow_data para un clon limpio.

El backend SQLite y los artefactos no viven en git: se publican como adjuntos
del release `mlflow-estado` del repositorio. Hay dos estados:

  final    (por defecto) cierre de la simulacion de noviembre: champion = v4
           (reentrenamiento aprobado), anterior = v3; v1 y v2 son los del PSet #3.
  inicial  el registry del PSet #3 (v2): champion = v1, run
           c9d52966980d491491e389ef3b7cf5fa. Para repetir la simulacion.

    python scripts/restaurar_mlflow.py                    # estado final
    python scripts/restaurar_mlflow.py --estado inicial   # estado de partida
    python scripts/restaurar_mlflow.py --archivo x.tgz    # usa un .tgz local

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
URL = "https://github.com/Dmt-155lbs/proyecto_final/releases/download/mlflow-estado/mlflow_data_{estado}.tgz"
SHA256 = {
    "final": "8b9bf0f8176f7131a27b2be7ca182ff6732d8c54d8abde1de61de3f166c970f4",
    "inicial": "2698f6328d17700b310e5274dd7b4ecfe11f2f9c1aeb0b5598d93f3abe1669e5",
}


def extraer(archivo: Path) -> None:
    with tarfile.open(archivo, "r:gz") as tar:
        for m in tar.getmembers():  # no permitir rutas que salgan del destino
            if m.name.startswith(("/", "..")) or ".." in Path(m.name).parts:
                raise SystemExit(f"ruta insegura en el archivo: {m.name}")
        tar.extractall(DESTINO, filter="data")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--archivo", help="mlflow_data.tgz ya descargado")
    ap.add_argument("--estado", choices=sorted(SHA256), default="final")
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
            url = URL.format(estado=a.estado)
            print(f"descargando {url} ...")
            urllib.request.urlretrieve(url, f)
            h = hashlib.sha256(f.read_bytes()).hexdigest()
            if h != SHA256[a.estado]:
                raise SystemExit(f"sha256 no coincide: {h}")
            print("sha256 verificado:", h)
            extraer(f)
    print("listo:", sorted(p.name for p in DESTINO.iterdir()))


if __name__ == "__main__":
    main()
