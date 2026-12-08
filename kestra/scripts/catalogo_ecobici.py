"""Construye el catalogo de archivos historicos de Ecobici.

Por que existe este script: Ecobici NO publica sus CSV con un nombre
predecible. Entre 2010 y 2026 hay al menos 6 patrones distintos:

    2013-01.csv                     (162 archivos)
    ecobici_2015_03.csv             (12)
    datos_abiertos_2016_05.csv      (2)
    2010-02-feb.csv                 (11, con mes en espanol)
    public_data_web_2026-07.csv     (2)
    public_data_web_2026-08_2.csv   (sufijo de recarga)

Por eso NO se puede armar la URL con una plantilla: hay que leer el indice
de la pagina y resolver cada periodo a su URL real. El resultado se cachea en
JSON para no depender de la pagina en cada ejecucion del pipeline.
"""
import json
import re
import sys
from pathlib import Path

import requests

INDICE = "https://ecobici.cdmx.gob.mx/datos-abiertos/"
BASE = "https://ecobici.cdmx.gob.mx"
CACHE = Path(__file__).parent / "catalogo_ecobici.json"

MESES_ES = {
    "ene": "01", "feb": "02", "mar": "03", "abr": "04", "may": "05", "jun": "06",
    "jul": "07", "ago": "08", "sep": "09", "oct": "10", "nov": "11", "dic": "12",
}
MESES_LARGOS = {
    "enero": "01", "febrero": "02", "marzo": "03", "abril": "04",
    "mayo": "05", "junio": "06", "julio": "07", "agosto": "08",
    "septiembre": "09", "setiembre": "09", "octubre": "10",
    "noviembre": "11", "diciembre": "12",
}


def periodo_de(nombre: str) -> str | None:
    """Extrae el periodo YYYY-MM del nombre de archivo, sea cual sea el patron."""
    # 2010-02-feb.csv -> el mes en texto manda sobre el numero
    m = re.search(r"(\d{4})-(\d{2})-([a-z]{3})\.csv$", nombre)
    if m and m.group(3) in MESES_ES:
        return f"{m.group(1)}-{MESES_ES[m.group(3)]}"
    # ecobici_2024_enero.csv | datosabiertos_2023_octubre.csv
    m = re.search(r"(\d{4})_([a-z]+)\.csv$", nombre)
    if m and m.group(2) in MESES_LARGOS:
        return f"{m.group(1)}-{MESES_LARGOS[m.group(2)]}"
    # 2013-01.csv | public_data_web_2026-08_2.csv | 2026-08-1.csv
    m = re.search(r"(\d{4})-(\d{2})(?:[-_]\d+)*\.csv$", nombre)
    if m:
        return f"{m.group(1)}-{m.group(2)}"
    # ecobici_2015_03.csv | datos_abiertos_2024_03-1-1.csv (sufijos repetidos)
    m = re.search(r"(\d{4})_(\d{2})(?:[-_]\d+)*\.csv$", nombre)
    if m:
        return f"{m.group(1)}-{m.group(2)}"
    # 202209.csv  (sin separador; se evalua al final para no capturar otros casos)
    m = re.search(r"(?:^|/)(\d{4})(\d{2})\.csv$", nombre)
    if m and "01" <= m.group(2) <= "12":
        return f"{m.group(1)}-{m.group(2)}"
    return None


def construir() -> dict[str, str]:
    r = requests.get(INDICE, timeout=90, headers={"User-Agent": "Mozilla/5.0"})
    r.raise_for_status()
    enlaces = sorted(set(re.findall(r'href="([^"]*?\.csv)"', r.text)))

    catalogo: dict[str, str] = {}
    sin_resolver = []
    for href in enlaces:
        url = href if href.startswith("http") else BASE + href
        p = periodo_de(href.rsplit("/", 1)[-1])
        if p is None:
            sin_resolver.append(href)
            continue
        # Si un periodo aparece mas de una vez (recargas tipo "_2"),
        # gana el ultimo: es la version corregida por el publicador.
        catalogo[p] = url

    if sin_resolver:
        print(f"AVISO: {len(sin_resolver)} archivos sin periodo reconocible:", file=sys.stderr)
        for h in sin_resolver[:5]:
            print(f"  {h}", file=sys.stderr)

    return dict(sorted(catalogo.items()))


def cargar(refrescar: bool = False) -> dict[str, str]:
    """Devuelve el catalogo, usando cache salvo que se pida refrescar."""
    if CACHE.exists() and not refrescar:
        return json.loads(CACHE.read_text(encoding="utf-8"))
    cat = construir()
    CACHE.write_text(json.dumps(cat, indent=1, ensure_ascii=False), encoding="utf-8")
    return cat


if __name__ == "__main__":
    cat = cargar(refrescar="--refrescar" in sys.argv)
    print(f"{len(cat)} periodos disponibles: {min(cat)} .. {max(cat)}")
    for p in list(cat)[-6:]:
        print(f"  {p}  ->  {cat[p].rsplit('/', 1)[-1]}")
