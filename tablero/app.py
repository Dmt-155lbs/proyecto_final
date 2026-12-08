"""Tablero de monitoreo de produccion (PSet #4) - Ecobici, prediccion de salidas.

Muestra, lote por lote (L01..L10): sistema, modelo, desempeno tecnico y de
negocio, deriva (PSI), alertas, reentrenamientos y subgrupos, mas un panel en
vivo de la API.

Fuentes de datos (en este orden):
  1. TABLERO_DEMO_CSV_DIR  -> CSV (monitoreo.csv, alertas.csv, reentrenamientos.csv)
  2. Snowflake (SNOWFLAKE_* en el entorno), esquema ECOBICI.PRODUCCION

Es autocontenido (en Docker el contexto de build es solo ./tablero). Las
funciones de carga y de armado de datos se pueden importar sin Streamlit
activo; la interfaz vive en main().
"""
from __future__ import annotations

import json
import os
import re
from pathlib import Path

import numpy as np
import pandas as pd

API_URL = os.environ.get("API_URL", "http://localhost:8000")
UMBRALES_DEFECTO = {"psi_alerta": 0.25, "psi_advertencia": 0.10,
                    "mae_cv_umbral": 1.809, "costo_lote_umbral": 2.88}
COLOR_SEV = {"Critica": "#7b1fa2", "Alta": "#d32f2f", "Media": "#f57c00", "Baja": "#fbc02d"}
ORDEN_SEV = ["Critica", "Alta", "Media", "Baja"]
TABLAS = {"monitoreo": "MONITOREO", "alertas": "ALERTAS", "reentrenamientos": "REENTRENAMIENTOS"}


# ------------------------------------------------------------------ umbrales
def cargar_umbrales() -> dict:
    """umbrales.json (repo local o junto a app.py) o valores por defecto."""
    u = dict(UMBRALES_DEFECTO)
    qui = Path(__file__).resolve()
    for ruta in (qui.parent / "umbrales.json", qui.parents[1] / "monitoreo" / "umbrales.json"):
        try:
            if ruta.exists():
                u.update(json.loads(ruta.read_text(encoding="utf-8")))
                break
        except Exception:
            pass
    return u


# ------------------------------------------------------------------ conexion
def _conectar_snowflake(esquema: str = "PRODUCCION"):
    import snowflake.connector

    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"], user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"], role=os.environ.get("SNOWFLAKE_ROLE"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "ECOBICI"), schema=esquema,
        login_timeout=60, network_timeout=300)


def consulta_snowflake(sql: str, esquema: str = "PRODUCCION") -> pd.DataFrame:
    cn = _conectar_snowflake(esquema)
    try:
        cur = cn.cursor()
        cur.execute(sql)
        df = cur.fetch_pandas_all()
    finally:
        cn.close()
    df.columns = [c.lower() for c in df.columns]
    return df


def faltan_credenciales() -> list[str]:
    req = ["SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD"]
    return [k for k in req if not os.environ.get(k)]


# -------------------------------------------------------------------- carga
def _normalizar(df: pd.DataFrame, nombre: str) -> pd.DataFrame:
    df = df.copy()
    df.columns = [c.lower() for c in df.columns]
    for c in ("ts", "ts_calculo", "ts_alerta"):
        if c in df.columns:
            df[c] = pd.to_datetime(df[c], errors="coerce")
    if nombre == "monitoreo":
        df["valor"] = pd.to_numeric(df["valor"], errors="coerce")
    if nombre == "alertas" and "valor" in df.columns:
        df["valor"] = pd.to_numeric(df["valor"], errors="coerce")
    if nombre == "reentrenamientos":
        for c in ("costo_champion", "costo_challenger", "mae_champion", "mae_challenger"):
            if c in df.columns:
                df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


def cargar_tablas() -> tuple[dict, str, str | None]:
    """Devuelve (tablas, fuente, error). tablas = {nombre: DataFrame} (pueden ir vacias)."""
    dir_demo = os.environ.get("TABLERO_DEMO_CSV_DIR")
    vacias = {k: pd.DataFrame() for k in TABLAS}
    if dir_demo:
        out, faltan = {}, []
        for k in TABLAS:
            ruta = Path(dir_demo) / f"{k}.csv"
            if ruta.exists():
                out[k] = _normalizar(pd.read_csv(ruta), k)
            else:
                out[k] = pd.DataFrame()
                faltan.append(ruta.name)
        err = f"Faltan archivos en {dir_demo}: {', '.join(faltan)}" if faltan else None
        return out, f"CSV (modo demo): {dir_demo}", err
    falt = faltan_credenciales()
    if falt:
        return vacias, "sin fuente", ("Faltan variables de entorno de Snowflake: " + ", ".join(falt)
                                      + ". Defina SNOWFLAKE_* o TABLERO_DEMO_CSV_DIR.")
    out = dict(vacias)
    errores = []
    for k, tabla in TABLAS.items():
        try:
            out[k] = _normalizar(consulta_snowflake(f"SELECT * FROM ECOBICI.PRODUCCION.{tabla}"), k)
        except Exception as e:  # una tabla caida no tumba el tablero
            errores.append(f"{tabla}: {str(e)[:200]}")
    return out, "Snowflake ECOBICI.PRODUCCION", ("; ".join(errores) or None)


# ------------------------------------------------------------ armado de datos
def _clave_lote(x: str):
    m = re.search(r"(\d+)", str(x))
    return (int(m.group(1)) if m else 10**6, str(x))


def orden_lotes(*dfs: pd.DataFrame) -> list[str]:
    ids = set()
    for d in dfs:
        if d is not None and len(d) and "lote_id" in d.columns:
            ids |= set(d["lote_id"].dropna().astype(str))
    return sorted(ids, key=_clave_lote)


def ultima_version(mon: pd.DataFrame) -> pd.DataFrame:
    """Si un lote se recalculo, deja la fila mas reciente por (lote, tipo, metrica, feature)."""
    if mon.empty:
        return mon
    claves = ["lote_id", "tipo", "metrica", "feature"]
    m = mon.copy()
    m["feature"] = m["feature"].fillna("")
    if "ts_calculo" in m.columns:
        m = m.sort_values("ts_calculo")
    return m.drop_duplicates(claves, keep="last")


def ancho(mon: pd.DataFrame, tipo: str, lotes: list[str], metricas: list[str] | None = None) -> pd.DataFrame:
    """Tabla lote x metrica (solo filas sin feature) para un tipo."""
    if mon.empty:
        return pd.DataFrame(index=lotes)
    d = mon[(mon["tipo"] == tipo) & (mon["feature"].fillna("") == "")]
    if metricas is not None:
        d = d[d["metrica"].isin(metricas)]
    if d.empty:
        return pd.DataFrame(index=lotes)
    p = d.pivot_table(index="lote_id", columns="metrica", values="valor", aggfunc="last")
    return p.reindex(lotes)


def psi_por_feature(mon: pd.DataFrame, lotes: list[str], solo_alerta: bool = True) -> pd.DataFrame:
    """Matriz feature x lote con el PSI."""
    if mon.empty:
        return pd.DataFrame()
    d = mon[(mon["tipo"] == "deriva") & (mon["metrica"] == "psi")]
    if solo_alerta and "detalle" in d.columns and (d["detalle"] == "alerta").any():
        d = d[d["detalle"] == "alerta"]
    if d.empty:
        return pd.DataFrame()
    p = d.pivot_table(index="feature", columns="lote_id", values="valor", aggfunc="last")
    return p.reindex(columns=[l for l in lotes if l in p.columns])


def subgrupos(mon: pd.DataFrame) -> pd.DataFrame:
    """Largo -> columnas: lote_id, grupo ('tamano'/'zona'), nivel, metricas..."""
    if mon.empty:
        return pd.DataFrame()
    d = mon[mon["tipo"] == "subgrupo"].copy()
    if d.empty:
        return pd.DataFrame()
    sp = d["feature"].astype(str).str.split("=", n=1, expand=True)
    d["grupo"] = sp[0]
    d["nivel"] = sp[1] if sp.shape[1] > 1 else ""
    p = d.pivot_table(index=["lote_id", "grupo", "nivel"], columns="metrica", values="valor",
                      aggfunc="last").reset_index()
    p["_o"] = p["lote_id"].map(_clave_lote)
    return p.sort_values(["grupo", "nivel", "_o"]).drop(columns="_o").reset_index(drop=True)


def diagnosticos(mon: pd.DataFrame) -> pd.DataFrame:
    if mon.empty:
        return pd.DataFrame()
    d = mon[(mon["tipo"] == "desempeno") & (mon["metrica"] == "diagnostico_cae")].copy()
    if d.empty:
        return pd.DataFrame()
    sp = d["detalle"].fillna("").astype(str).str.split("|", n=1, expand=True)
    d["diagnostico"] = sp[0].str.strip()
    d["accion"] = sp[1].str.strip() if sp.shape[1] > 1 else ""
    d["_o"] = d["lote_id"].map(_clave_lote)
    return d.sort_values("_o")[["lote_id", "diagnostico", "accion"]].reset_index(drop=True)


def lotes_reentrenamiento(ree: pd.DataFrame) -> list[tuple[str, str]]:
    """Lista (lote, etiqueta) para las lineas verticales."""
    if ree is None or ree.empty:
        return []
    out = []
    for _, r in ree.iterrows():
        dec = str(r.get("decision", "") or "")
        for col, pref in (("lote_disparo", "disparo"), ("lote_evaluacion", "eval")):
            v = r.get(col)
            if pd.notna(v) and str(v):
                out.append((str(v), f"{pref}: {dec}" if pref == "eval" else "reentrena"))
    return out


# ---------------------------------------------------------------- graficos
def _figura(titulo: str, lotes: list[str]):
    import plotly.graph_objects as go

    fig = go.Figure()
    fig.update_layout(title=titulo, height=340, margin=dict(l=10, r=10, t=50, b=10),
                      xaxis=dict(categoryorder="array", categoryarray=lotes, title="lote"),
                      legend=dict(orientation="h", y=-0.2))
    return fig


def _decorar(fig, lotes, ree, alertas, filtro_alertas, serie_max):
    """Lineas verticales de reentrenamiento y marcadores de alertas por severidad."""
    import plotly.graph_objects as go

    for lote, txt in lotes_reentrenamiento(ree):
        if lote in lotes:
            fig.add_shape(type="line", x0=lote, x1=lote, xref="x", yref="paper", y0=0, y1=1,
                          line=dict(color="#455a64", width=1.5, dash="dot"))
            fig.add_annotation(x=lote, y=1, xref="x", yref="paper", text=txt, showarrow=False,
                               yanchor="bottom", font=dict(size=9, color="#455a64"))
    if alertas is None or alertas.empty or serie_max is None:
        return fig
    a = alertas
    if filtro_alertas:
        pat = "|".join(filtro_alertas)
        a = a[a["alerta_id"].astype(str).str.contains(pat, case=False, regex=True)]
    for sev in ORDEN_SEV:
        s = a[a["severidad"] == sev]
        lts = [l for l in lotes if l in set(s["lote_id"])]
        if not lts:
            continue
        ys = [serie_max.get(l, np.nan) for l in lts]
        txt = [", ".join(sorted(set(s.loc[s["lote_id"] == l, "alerta_id"].astype(str)))) for l in lts]
        fig.add_trace(go.Scatter(x=lts, y=ys, mode="markers", name=f"alerta {sev}", text=txt,
                                 hovertemplate="%{x}: %{text}<extra></extra>",
                                 marker=dict(symbol="triangle-down", size=13, color=COLOR_SEV[sev],
                                             line=dict(width=1, color="white"))))
    return fig


def fig_lineas(titulo, df, cols, lotes, ree=None, alertas=None, filtro_alertas=None,
               hlines=None, nombres=None, barras=False, y_titulo=None):
    import plotly.graph_objects as go

    fig = _figura(titulo, lotes)
    cols = [c for c in cols if c in df.columns]
    for c in cols:
        nom = (nombres or {}).get(c, c)
        if barras:
            fig.add_trace(go.Bar(x=lotes, y=df[c].reindex(lotes), name=nom))
        else:
            fig.add_trace(go.Scatter(x=lotes, y=df[c].reindex(lotes), mode="lines+markers", name=nom))
    for y, etiqueta, color in (hlines or []):
        if y is not None:
            fig.add_hline(y=y, line=dict(color=color, dash="dash", width=1.5),
                          annotation_text=etiqueta, annotation_position="top left",
                          annotation_font_size=10)
    if y_titulo:
        fig.update_yaxes(title=y_titulo)
    smax = df[cols].max(axis=1) if cols else None
    return _decorar(fig, lotes, ree, alertas, filtro_alertas, smax)


def fig_psi(psi: pd.DataFrame, lotes, u, ree=None):
    import plotly.graph_objects as go

    fig = _figura("PSI por feature de flujo (lote vs referencia)", lotes)
    for f in psi.index:
        fig.add_trace(go.Scatter(x=list(psi.columns), y=psi.loc[f].values, mode="lines+markers", name=f))
    fig.add_hline(y=u["psi_advertencia"], line=dict(color="#fbc02d", dash="dash"),
                  annotation_text=f"advertencia {u['psi_advertencia']}", annotation_position="top left")
    fig.add_hline(y=u["psi_alerta"], line=dict(color="#d32f2f", dash="dash"),
                  annotation_text=f"alerta {u['psi_alerta']}", annotation_position="top left")
    fig.update_yaxes(title="PSI")
    return _decorar(fig, lotes, ree, None, None, None)


def fig_heatmap(psi: pd.DataFrame, u):
    import plotly.graph_objects as go

    z = psi.values.astype(float)
    fig = go.Figure(go.Heatmap(z=z, x=list(psi.columns), y=list(psi.index), zmin=0,
                               zmax=max(float(np.nanmax(z)) if z.size else 0.3, u["psi_alerta"] * 1.2),
                               colorscale=[[0, "#e8f5e9"], [u["psi_advertencia"] / max(u["psi_alerta"] * 1.2, 1e-9), "#fff9c4"],
                                           [u["psi_alerta"] / max(u["psi_alerta"] * 1.2, 1e-9), "#ef9a9a"],
                                           [1, "#b71c1c"]],
                               text=np.round(z, 2), texttemplate="%{text}", colorbar=dict(title="PSI")))
    fig.update_layout(title="Mapa de calor del PSI", height=max(260, 40 * len(psi.index) + 100),
                      margin=dict(l=10, r=10, t=50, b=10))
    return fig


# ----------------------------------------------------------------- API viva
def consultar_api(ruta: str, timeout: float = 4.0):
    import requests

    try:
        r = requests.get(API_URL.rstrip("/") + ruta, timeout=timeout)
        r.raise_for_status()
        return r.json(), None
    except Exception as e:
        return None, str(e)[:200]


# --------------------------------------------------------------------- UI
def main():
    import streamlit as st

    st.set_page_config(page_title="Ecobici - Monitoreo de produccion", layout="wide")

    @st.cache_data(ttl=60, show_spinner="Consultando datos...")
    def _tablas():
        return cargar_tablas()

    u = cargar_umbrales()
    st.title("Ecobici CDMX - Monitoreo de produccion")
    st.caption("Modelo: salidas en los proximos 60 min por estacion x franja de 15 min. "
               "Simulacion de 10 lotes (L07-L10 con deriva inducida: salidas x1.5).")

    with st.sidebar:
        st.header("Controles")
        if st.button("Refrescar datos"):
            st.cache_data.clear()
            st.rerun()
        marcar = st.checkbox("Marcar alertas en los graficos", True)
        solo_alerta = st.checkbox("PSI: solo features de flujo (alertan)", True)
        st.write(f"API: `{API_URL}`")

    tablas, fuente, error = _tablas()
    mon, ale, ree = tablas["monitoreo"], tablas["alertas"], tablas["reentrenamientos"]
    st.sidebar.write(f"Fuente: {fuente}")
    if error:
        st.warning(error)
    if mon.empty:
        st.error("No hay datos en MONITOREO todavia. Corra la simulacion (Kestra: lotes + monitoreo) "
                 "o defina TABLERO_DEMO_CSV_DIR con los CSV de docs/.")
        _panel_api(st)
        return

    mon = ultima_version(mon)
    lotes = orden_lotes(mon, ale, ree)
    al = ale if marcar else None
    rr = ree if not ree.empty else None
    st.success(f"{len(lotes)} lotes con datos ({lotes[0]} a {lotes[-1]}) | {len(ale)} alertas | "
               f"{len(ree)} reentrenamientos")

    t_sis, t_mod, t_des, t_der, t_ale, t_ree, t_sub, t_api = st.tabs(
        ["Sistema", "Modelo", "Desempeno", "Deriva", "Alertas", "Reentrenamientos", "Subgrupos", "API en vivo"])

    # (a) sistema
    with t_sis:
        s = ancho(mon, "sistema", lotes)
        c1, c2 = st.columns(2)
        c1.plotly_chart(fig_lineas("Latencia por solicitud (ms)", s, ["latencia_p50_ms", "latencia_p95_ms"],
                                   lotes, rr, al, ["latencia"], y_titulo="ms"), width="stretch")
        c2.plotly_chart(fig_lineas("Latencia p95 por 1000 filas (ms)", s, ["latencia_p95_ms_por_1000"],
                                   lotes, rr, al, ["latencia"], y_titulo="ms / 1000 filas"),
                        width="stretch")
        c3, c4 = st.columns(2)
        c3.plotly_chart(fig_lineas("Tasa de errores", s, ["tasa_4xx", "tasa_5xx"], lotes, rr, al,
                                   ["5xx", "4xx"], y_titulo="proporcion"), width="stretch")
        c4.plotly_chart(fig_lineas("Disponibilidad", s, ["disponibilidad"], lotes, rr, al,
                                   ["disponibilidad"]), width="stretch")
        c5, c6 = st.columns(2)
        c5.plotly_chart(fig_lineas("Volumen: solicitudes", s, ["solicitudes"], lotes, rr, None, barras=True),
                        width="stretch")
        c6.plotly_chart(fig_lineas("Volumen: filas predichas", s, ["filas_predichas"], lotes, rr, None,
                                   barras=True), width="stretch")

    # (b) modelo
    with t_mod:
        m = ancho(mon, "modelo", lotes)
        c1, c2 = st.columns(2)
        c1.plotly_chart(fig_lineas("Distribucion de la prediccion", m,
                                   ["prediccion_media", "prediccion_p50", "prediccion_p90"], lotes, rr,
                                   al, ["psi"], y_titulo="salidas 60 min"), width="stretch")
        c2.plotly_chart(fig_lineas("Tasas de decision", m,
                                   ["tasa_reponer", "tasa_sin_accion", "tasa_sin_inventario"], lotes, rr),
                        width="stretch")
        c3, c4 = st.columns(2)
        c3.plotly_chart(fig_lineas("Fraccion servida por el respaldo", m, ["fraccion_respaldo"], lotes, rr,
                                   barras=True), width="stretch")
        det = mon[(mon["tipo"] == "modelo") & mon["detalle"].notna()]
        if len(det):
            v = (det.groupby("lote_id")["detalle"].agg(lambda x: " | ".join(sorted(set(map(str, x)))))
                 .reindex(lotes).rename("versiones del modelo").to_frame())
            c4.write("Versiones del modelo usadas por lote")
            c4.dataframe(v, width="stretch")

    # (b) desempeno
    with t_des:
        d = ancho(mon, "desempeno", lotes)
        n = ancho(mon, "negocio", lotes)
        st.caption("El desempeno del lote k se mide cuando llega su target (despues de los 60 min "
                   "siguientes); aqui cada punto es el lote evaluado.")
        c1, c2 = st.columns(2)
        c1.plotly_chart(fig_lineas("Metrica tecnica: MAE por lote", d, ["mae", "rmse"], lotes, rr, al,
                                   ["mae"], hlines=[(u["mae_cv_umbral"], f"umbral MAE {u['mae_cv_umbral']}",
                                                     "#d32f2f")], y_titulo="salidas"),
                        width="stretch")
        c2.plotly_chart(fig_lineas("Metrica de negocio: costo 3:1 por estacion-hora", n,
                                   ["costo_modelo", "costo_linea_base", "costo_no_anticipar"], lotes, rr, al,
                                   ["costo", "peor_que"],
                                   hlines=[(u["costo_lote_umbral"], f"umbral costo {u['costo_lote_umbral']}",
                                            "#d32f2f")],
                                   nombres={"costo_modelo": "modelo", "costo_linea_base": "linea base",
                                            "costo_no_anticipar": "no anticipar"}),
                        width="stretch")
        c3, c4 = st.columns(2)
        c3.plotly_chart(fig_lineas("Recall@10 (camiones)", n,
                                   ["recall_at_10_modelo", "recall_at_10_linea_base"], lotes, rr,
                                   nombres={"recall_at_10_modelo": "modelo",
                                            "recall_at_10_linea_base": "linea base"}),
                        width="stretch")
        c4.plotly_chart(fig_lineas("Ahorro vs linea base (%)", n, ["ahorro_vs_linea_base_pct"], lotes, rr,
                                   al, ["peor_que"], barras=True, y_titulo="%"), width="stretch")
        cols_bici = [c for c in n.columns if c.startswith("bicis_no_anticipadas")]
        if cols_bici:
            st.plotly_chart(fig_lineas("Bicis no anticipadas", n, cols_bici, lotes, rr),
                            width="stretch")
        dg = diagnosticos(mon)
        if len(dg):
            st.subheader("Diagnostico de caidas de desempeno")
            st.dataframe(dg, width="stretch", hide_index=True)

    # (c) deriva
    with t_der:
        psi = psi_por_feature(mon, lotes, solo_alerta)
        if psi.empty:
            st.info("Sin metricas de deriva (tipo 'deriva', metrica 'psi').")
        else:
            st.plotly_chart(fig_heatmap(psi, u), width="stretch")
            st.plotly_chart(fig_psi(psi, lotes, u, rr), width="stretch")
            mx = psi.max().rename("psi_max").to_frame().T
            st.dataframe(mx.round(3), width="stretch")

    # (d) alertas
    with t_ale:
        if ale.empty:
            st.info("No hay alertas registradas.")
        else:
            c1, c2 = st.columns(2)
            sev = st.multiselect("Severidad", ORDEN_SEV, default=ORDEN_SEV)
            lt = st.multiselect("Lote", lotes, default=lotes)
            f = ale[ale["severidad"].isin(sev) & ale["lote_id"].isin(lt)].copy()
            f["_o"] = f["lote_id"].map(_clave_lote)
            f = f.sort_values(["_o", "severidad"]).drop(columns="_o")
            r = f.groupby(["lote_id", "severidad"]).size().reset_index(name="n")
            import plotly.express as px
            fig = px.bar(r, x="lote_id", y="n", color="severidad", color_discrete_map=COLOR_SEV,
                         category_orders={"lote_id": lotes}, title="Alertas por lote y severidad")
            fig.update_layout(height=320, margin=dict(l=10, r=10, t=50, b=10))
            st.plotly_chart(fig, width="stretch")
            st.dataframe(f, width="stretch", hide_index=True)

    # (e) reentrenamientos
    with t_ree:
        if ree.empty:
            st.info("Aun no hay reentrenamientos registrados.")
        else:
            cols = ["lote_disparo", "motivo", "version_champion", "version_challenger", "lote_evaluacion",
                    "costo_champion", "costo_challenger", "mae_champion", "mae_challenger",
                    "regla_recomienda", "decision", "comentario", "ts"]
            st.dataframe(ree[[c for c in cols if c in ree.columns]], width="stretch",
                         hide_index=True)
            st.caption("Las lineas verticales punteadas en los graficos marcan el lote que disparo cada "
                       "reentrenamiento y el lote donde se evaluo el challenger.")

    # (f) subgrupos
    with t_sub:
        sg = subgrupos(mon)
        if sg.empty:
            st.info("Sin metricas por subgrupo.")
        else:
            grupo = st.radio("Subgrupo", sorted(sg["grupo"].unique()), horizontal=True)
            metr = [c for c in ("mae", "costo_modelo", "tasa_reponer", "salidas_media", "filas")
                    if c in sg.columns]
            metrica = st.selectbox("Metrica", metr)
            g = sg[sg["grupo"] == grupo]
            import plotly.express as px
            fig = px.line(g, x="lote_id", y=metrica, color="nivel", markers=True,
                          category_orders={"lote_id": lotes}, title=f"{metrica} por {grupo}")
            fig.update_layout(height=340, margin=dict(l=10, r=10, t=50, b=10))
            st.plotly_chart(fig, width="stretch")
            st.dataframe(g, width="stretch", hide_index=True)

    with t_api:
        _panel_api(st, contenedor=False)


def _panel_api(st, contenedor=True):
    if contenedor:
        st.subheader("API en vivo")
    st.caption(f"Consultando {API_URL} (/salud, /modelo, /metricas)")
    c1, c2 = st.columns(2)
    salud, e1 = consultar_api("/salud")
    modelo, e2 = consultar_api("/modelo")
    met, e3 = consultar_api("/metricas")
    with c1:
        st.markdown("**/salud**")
        if salud:
            (st.success if salud.get("estado") == "ok" else st.warning)(f"Estado: {salud.get('estado')}")
            st.json(salud)
        else:
            st.error(f"API no disponible: {e1}")
        st.markdown("**/modelo**")
        st.json(modelo) if modelo else st.warning(f"Sin datos: {e2}")
    with c2:
        st.markdown("**/metricas**")
        if met:
            al = met.get("alertas") or []
            if al:
                st.error(f"{len(al)} alerta(s) del servicio")
                st.dataframe(pd.DataFrame(al), width="stretch", hide_index=True)
            else:
                st.success("Sin alertas del servicio")
            st.json({k: v for k, v in met.items() if k != "alertas"})
        else:
            st.warning(f"Sin datos: {e3}")


if __name__ == "__main__":
    main()
