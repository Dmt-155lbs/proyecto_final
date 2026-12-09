# Decisión de modelo y versiones

## Modelo elegido en el PSet #3

| | |
|---|---|
| Modelo | LightGBM con pérdida cuantil 0,75, dentro del Pipeline de `src/pipeline.py` (25 entradas, perfil estacional ajustado dentro del pipeline) |
| Registro | `ecobici-modelo`, **versión 1** |
| Run | `c9d52966980d491491e389ef3b7cf5fa` (experimento `ecobici-rebalanceo`, `final_champion_lightgbm`) |
| Datos | Train 2025-09-01 a 2026-09-29, 25.795.968 filas, hash `7711a0bef7a1cc37` |
| CV (3 pliegues temporales) | costo 3:1 2,389 ± 0,049; MAE 1,757 ± 0,026 |
| Test (octubre 2026, una sola evaluación) | costo 3:1 2,419; MAE 1,703; recall@10 0,699 [0,644; 0,749]; 727 mil bicis no anticipadas |
| Línea base de negocio (perfil estacional) | test: costo 3,139; MAE 1,560; 1,60 M bicis no anticipadas |

Regla de selección fijada antes del test: menor costo 3:1 de CV entre los modelos ajustados y registrables, confirmado solo si no pierde recall@10 frente a la línea base. El challenger (MLP, versión 2) quedó 0,291 por encima en costo de CV, más que la mayor desviación entre pliegues (0,144). Fuente: `docs/historial/PSet3_memo.md`, secciones 6 y 7, y `docs/corridas.csv`.

## Historia de versiones

| Versión | Origen | Run | Evaluación | Estado |
|---|---|---|---|---|
| v1 | LightGBM cuantil 0,75 (PSet #3) | `c9d52966980d491491e389ef3b7cf5fa` | test oct-2026: costo 2,419 | Sirvió L01 a L09 de la simulación. Alias `champion` hasta la promoción de v3. |
| v2 | MLP, challenger del PSet #3 | `fab306393c3d4e82ae9f765463310915` | test oct-2026: costo 2,823; CV 2,680 | No se promovió: pierde en costo. |
| v3 | Reentrenamiento por continuación, disparo L08 | `f0506fd1b8004e789d5f77b7c1f91b74` | L08: costo 4,241 (v1) a 4,109 (v3) | Promovida por una persona tras L09; sirvió L10. Hoy alias `anterior`. |
| v4 | Reentrenamiento por continuación sobre v3, disparo L10 | `3ff9f8e7e15f4745aa7ece9eb5a6e3b0` | L10: costo 3,376 (v3) a 3,055 (v4) | Promovida por una persona al cierre. Hoy alias `champion`. |

Aliases actuales en el registro: `champion` = v4, `anterior` = v3. El rollback (mover `champion` a otra versión) se demostró con v4 a v1 y de vuelta, sin reconstruir la imagen de la API. Fuentes: `docs/reentrenamientos.csv`, `docs/reentrenamientos_snowflake.csv` y `docs/contrafactual_modelos.csv`. El primer intento del reentrenamiento de L08 (run `5215d923248242deb0ae56544aa1f29f`) quedó `FAILED` y no produjo versión (ver `docs/cambios.md`, sección 4.1).
