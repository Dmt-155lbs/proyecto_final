"""Esquemas de entrada y salida de la API.

La entrada coincide con la firma registrada en MLflow para `ecobici-modelo`
(24 columnas: ver tests/fixtures/modelo/MLmodel). Pydantic valida tipos,
rangos y categorias permitidas; una entrada invalida devuelve 422 con el campo
que fallo. Los rangos salen del perfil de la OBT de entrenamiento
(sep-2025 .. sep-2026), con margen: un conteo de 15 min por encima de 300 no se
observo nunca (maximo historico 130) y casi seguro es un error de la fuente.

`bicis_disponibles` NO es parte de la firma del modelo: es el inventario GBFS
al cierre de la franja y solo se usa para convertir la prediccion en la
accion del PSet #1 (reponer o no).
"""
from __future__ import annotations

from datetime import date
from typing import Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, model_validator

PeriodoDelDia = Literal["Madrugada", "Manana", "Mediodia", "Tarde", "Noche"]
Tamano = Literal["Chica (<20)", "Mediana (20-34)", "Grande (35+)", "Sin dato"]

MAX_CONTEO_15M = 300     # salidas/llegadas en una franja de 15 min
MAX_CONTEO_60M = 1200    # suma de 4 franjas


class EntradaPrediccion(BaseModel):
    """Una fila de la OBT al cierre de la franja t (estacion x dia x 15 min)."""

    model_config = ConfigDict(extra="forbid", json_schema_extra={"example": {
        "estacion_codigo": "001", "franja_key": 32, "fecha": "2026-11-18",
        "latitud": 19.4338, "longitud": -99.1680, "capacidad_actual": 35,
        "hora": 8, "dia_semana": 3, "salidas": 3, "llegadas": 1,
        "salidas_lag_15m": 2, "llegadas_lag_15m": 0, "salidas_ultima_hora": 7,
        "llegadas_ultima_hora": 2, "salidas_mismo_momento_ayer": 4,
        "salidas_mismo_momento_semana_pasada": 3,
        "llegadas_mismo_momento_semana_pasada": 1, "es_fin_de_semana": 0,
        "es_feriado": 0, "es_dia_laboral": 1, "es_hora_pico": 1,
        "es_estacion_doble": 0, "periodo_del_dia": "Manana",
        "tamano": "Grande (35+)", "bicis_disponibles": 6}})

    # llaves
    estacion_codigo: str = Field(min_length=1, max_length=20,
                                 description="Codigo de la cicloestacion, p. ej. '001' o '271-272'")
    franja_key: int = Field(ge=0, le=95, description="Franja de 15 min del dia (0 = 00:00)")
    fecha: date
    # atributos de la estacion (faltan en 5 estaciones temporales: el pipeline imputa)
    latitud: Optional[float] = Field(None, ge=19.0, le=19.8)
    longitud: Optional[float] = Field(None, ge=-99.5, le=-98.8)
    capacidad_actual: Optional[float] = Field(None, ge=1, le=150)
    # calendario
    hora: int = Field(ge=0, le=23)
    dia_semana: int = Field(ge=1, le=7, description="1 = lunes .. 7 = domingo")
    # flujo observado y rezagos (solo pasado)
    salidas: float = Field(ge=0, le=MAX_CONTEO_15M)
    llegadas: float = Field(ge=0, le=MAX_CONTEO_15M)
    salidas_lag_15m: float = Field(ge=0, le=MAX_CONTEO_15M)
    llegadas_lag_15m: float = Field(ge=0, le=MAX_CONTEO_15M)
    salidas_ultima_hora: float = Field(ge=0, le=MAX_CONTEO_60M)
    llegadas_ultima_hora: float = Field(ge=0, le=MAX_CONTEO_60M)
    salidas_mismo_momento_ayer: Optional[float] = Field(None, ge=0, le=MAX_CONTEO_15M)
    salidas_mismo_momento_semana_pasada: Optional[float] = Field(None, ge=0, le=MAX_CONTEO_15M)
    llegadas_mismo_momento_semana_pasada: Optional[float] = Field(None, ge=0, le=MAX_CONTEO_15M)
    # binarias
    es_fin_de_semana: Literal[0, 1]
    es_feriado: Literal[0, 1]
    es_dia_laboral: Literal[0, 1]
    es_hora_pico: Literal[0, 1]
    es_estacion_doble: Literal[0, 1]
    # categoricas
    periodo_del_dia: PeriodoDelDia
    tamano: Tamano
    # fuera de la firma: solo para la decision
    bicis_disponibles: Optional[int] = Field(None, ge=0, le=150,
                                             description="Inventario GBFS al cierre de t (opcional)")

    @model_validator(mode="after")
    def _coherencia(self):
        if self.hora != self.franja_key // 4:
            raise ValueError(f"hora ({self.hora}) no corresponde a franja_key "
                             f"({self.franja_key}): debe ser franja_key // 4 = {self.franja_key // 4}")
        if self.dia_semana != self.fecha.isoweekday():
            raise ValueError(f"dia_semana ({self.dia_semana}) no corresponde a fecha "
                             f"{self.fecha} (isoweekday = {self.fecha.isoweekday()})")
        if self.es_fin_de_semana != int(self.dia_semana >= 6):
            raise ValueError("es_fin_de_semana no corresponde a dia_semana")
        return self

    def a_fila(self) -> dict:
        """Fila con los tipos de la firma de MLflow (float / string)."""
        d = self.model_dump(exclude={"bicis_disponibles"})
        d["fecha"] = self.fecha.isoformat()
        for k, v in d.items():
            if k not in ("estacion_codigo", "fecha", "periodo_del_dia", "tamano"):
                d[k] = float("nan") if v is None else float(v)
        return d


class LoteEntrada(BaseModel):
    model_config = ConfigDict(extra="forbid")
    lote_id: Optional[str] = Field(None, max_length=40)
    filas: list[EntradaPrediccion] = Field(min_length=1, max_length=20_000)


class Prediccion(BaseModel):
    id_prediccion: str
    estacion_codigo: str
    fecha: date
    franja_key: int
    salidas_previstas_60m: float = Field(description="Cuantil 0.75 de las salidas en los proximos 60 min")
    decision: Literal["reponer", "sin_accion", "sin_inventario"]
    bicis_a_reponer: int
    inventario_proyectado: Optional[float]
    version_modelo: Optional[str]
    respaldo: bool = Field(description="True = se uso la linea base (perfil estacional), no el modelo")


class RespuestaLote(BaseModel):
    lote_id: Optional[str]
    n: int
    version_modelo: Optional[str]
    respaldo: bool
    latencia_ms: float
    predicciones: list[Prediccion]
