"""Carga del modelo por alias y modo de respaldo.

- El modelo se carga de MODELO_URI (por defecto models:/ecobici-modelo@champion).
  Un hilo revisa cada MODELO_REFRESCO_S segundos a que version apunta el alias
  y, si cambio (promocion o rollback), recarga SIN reconstruir la imagen.
- Si el modelo no carga (MLflow caido, artefacto corrupto), el servicio NO se
  cae: responde con la linea base de negocio del PSet #1 (perfil estacional
  ajustado con el train, archivo api/respaldo/perfil_estacional.joblib) y lo
  indica en cada respuesta (respaldo = true).
- Interruptor de respaldo: MODO_RESPALDO=1 al arrancar, o POST /respaldo con el
  token de administracion. Obliga a usar la regla de negocio aunque el modelo
  este sano (criterio de retirada, ver docs/criterio_retirada.md).
"""
from __future__ import annotations

import logging
import os
import sys
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import joblib
import numpy as np
import pandas as pd

RAIZ = Path(__file__).resolve().parents[1]
if str(RAIZ) not in sys.path:  # el pickle del modelo referencia src.pipeline
    sys.path.insert(0, str(RAIZ))

log = logging.getLogger("api.modelo")

NOMBRE_MODELO = os.environ.get("MODELO_NOMBRE", "ecobici-modelo")
MODELO_URI = os.environ.get("MODELO_URI", f"models:/{NOMBRE_MODELO}@champion")
RUTA_RESPALDO = Path(os.environ.get("RESPALDO_RUTA",
                                    RAIZ / "api" / "respaldo" / "perfil_estacional.joblib"))
REFRESCO_S = float(os.environ.get("MODELO_REFRESCO_S", "30"))


@dataclass
class EstadoModelo:
    modelo: object = None
    nombre: str = NOMBRE_MODELO
    uri: str = MODELO_URI
    alias: Optional[str] = None
    version: Optional[str] = None
    run_id: Optional[str] = None
    cargado_en: Optional[float] = None
    error: Optional[str] = None
    respaldo_forzado: bool = field(default_factory=lambda: os.environ.get("MODO_RESPALDO", "0") == "1")
    respaldo: object = None
    estaciones_vistas: frozenset = frozenset()

    @property
    def usa_respaldo(self) -> bool:
        return self.respaldo_forzado or self.modelo is None


def _alias_de(uri: str) -> Optional[str]:
    return uri.split("@", 1)[1] if uri.startswith("models:/") and "@" in uri else None


def _metadatos(uri: str) -> tuple[Optional[str], Optional[str]]:
    """(version, run_id) a la que apunta el URI, sin descargar el modelo."""
    alias = _alias_de(uri)
    if alias:
        from mlflow import MlflowClient
        v = MlflowClient().get_model_version_by_alias(NOMBRE_MODELO, alias)
        return str(v.version), v.run_id
    # ruta local (CI: tests/fixtures/modelo) -> run_id del MLmodel
    mlmodel = Path(uri) / "MLmodel"
    if mlmodel.exists():
        import yaml
        meta = yaml.safe_load(mlmodel.read_text(encoding="utf-8"))
        return os.environ.get("MODELO_VERSION_LOCAL", "fixture"), meta.get("run_id")
    return None, None


class GestorModelo:
    def __init__(self, uri: str = MODELO_URI):
        self.estado = EstadoModelo(uri=uri, alias=_alias_de(uri))
        self._candado = threading.Lock()
        self._hilo: Optional[threading.Thread] = None
        self._parar = threading.Event()
        self._cargar_respaldo()

    # ---------------------------------------------------------------- carga
    def _cargar_respaldo(self) -> None:
        try:
            self.estado.respaldo = joblib.load(RUTA_RESPALDO)
            tablas = self.estado.respaldo.perfil_.tablas_[-1]
            self.estado.estaciones_vistas = frozenset(
                str(e) for e in tablas.index.get_level_values("estacion_codigo").unique())
        except Exception as e:  # sin respaldo no hay red de seguridad: se reporta en /salud
            log.error("no se pudo cargar el respaldo %s: %s", RUTA_RESPALDO, e)

    def cargar(self) -> bool:
        """Carga (o recarga) el modelo del URI. Devuelve True si quedo cargado."""
        uri = self.estado.uri
        try:
            if os.environ.get("MODELO_FALLAR") == "1":  # para la prueba de respaldo
                raise RuntimeError("falla simulada (MODELO_FALLAR=1)")
            import mlflow.sklearn
            version, run_id = _metadatos(uri)
            modelo = mlflow.sklearn.load_model(uri)
            with self._candado:
                self.estado.modelo, self.estado.version, self.estado.run_id = modelo, version, run_id
                self.estado.cargado_en, self.estado.error = time.time(), None
            log.info("modelo cargado: %s (version %s, run %s)", uri, version, run_id)
            return True
        except Exception as e:
            with self._candado:
                self.estado.error = f"{type(e).__name__}: {e}"[:500]
            log.error("no se pudo cargar %s -> respaldo. %s", uri, self.estado.error)
            return False

    def revisar_alias(self) -> bool:
        """Recarga si el alias apunta a otra version. True si hubo cambio."""
        if not self.estado.alias:
            return False
        try:
            version, _ = _metadatos(self.estado.uri)
        except Exception as e:
            log.warning("no se pudo consultar el alias: %s", e)
            return False
        if version != self.estado.version or self.estado.modelo is None:
            log.info("alias %s: version %s -> %s, recargando", self.estado.alias,
                     self.estado.version, version)
            return self.cargar()
        return False

    def iniciar_vigilancia(self) -> None:
        if not self.estado.alias or REFRESCO_S <= 0:
            return

        def bucle():
            while not self._parar.wait(REFRESCO_S):
                self.revisar_alias()

        self._hilo = threading.Thread(target=bucle, daemon=True, name="vigilar-alias")
        self._hilo.start()

    def detener(self) -> None:
        self._parar.set()

    # ------------------------------------------------------------ prediccion
    def predecir(self, X: pd.DataFrame) -> tuple[np.ndarray, bool, Optional[str]]:
        """(predicciones, respaldo_usado, version). Nunca levanta por el modelo."""
        with self._candado:
            modelo, version = self.estado.modelo, self.estado.version
            forzado = self.estado.respaldo_forzado
        if modelo is not None and not forzado:
            try:
                yhat = np.asarray(modelo.predict(X), dtype="float64")
                return np.clip(yhat, 0, None), False, version
            except Exception as e:
                log.error("el modelo fallo al predecir -> respaldo: %s", e)
        if self.estado.respaldo is None:
            raise RuntimeError("ni modelo ni respaldo disponibles")
        yhat = np.asarray(self.estado.respaldo.predict(X), dtype="float64")
        return np.clip(yhat, 0, None), True, "respaldo-perfil-estacional"
