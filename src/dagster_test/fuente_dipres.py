"""Acceso HTTPS y descubrimiento de documentos publicados por DIPRES."""
import hashlib
import logging
import re
import time
from pathlib import Path
from urllib.parse import urljoin, urlsplit

import requests
from bs4 import BeautifulSoup

URL = "https://www.dipres.gob.cl/597/w3-multipropertyvalues-15145-38403.html#ley_partida"
HOST = urlsplit(URL).hostname
TAMANO_BLOQUE = 256 * 1024
LOG = logging.getLogger(__name__)


def copiar_respuesta(respuesta, destino):
    destino.seek(0)
    destino.truncate()
    huella = hashlib.sha256()
    total = 0
    for bloque in respuesta.iter_content(chunk_size=TAMANO_BLOQUE):
        destino.write(bloque)
        huella.update(bloque)
        total += len(bloque)
    destino.seek(0)
    return total, huella.hexdigest()


def obtener(sesion, url, destino=None):
    """Descarga el catálogo o escribe un archivo por bloques, con reintentos."""
    for intento in range(4):
        try:
            with sesion.get(url, timeout=(8, 45), stream=destino is not None) as respuesta:
                respuesta.raise_for_status()
                if respuesta.status_code != 200:
                    raise requests.HTTPError("Se esperaba HTTP 200", response=respuesta)
                if destino is None:
                    return respuesta
                return copiar_respuesta(respuesta, destino)
        except requests.RequestException as error:
            codigo = error.response.status_code if error.response is not None else None
            if intento == 3 or (codigo and codigo < 500 and codigo not in (408, 429)):
                raise
            LOG.warning("Reintento DIPRES", extra={
                "url": url, "intento": intento + 1, "http_status": codigo,
            })
            time.sleep(2 ** intento)


def descubrir(html):
    pagina = BeautifulSoup(html, "html.parser")
    seccion = pagina.select_one("#ley_partida")
    if not seccion or not pagina.title or "2027" not in pagina.title.get_text():
        raise ValueError("No se encontró la sección ley_partida de 2027")
    catalogo = {}
    for cabecera in seccion.select("h3.titulo-grupo"):
        # PVID es el identificador del organismo en el sitio, independiente del orden.
        codigo = re.search(r"\bpvid-(\d+)\b", " ".join(cabecera["class"]))
        nombre = cabecera.get_text(" ", strip=True)
        grupo = cabecera.find_next_sibling()
        if not codigo or not nombre or not grupo or grupo.name != "div":
            raise ValueError(f"Grupo de partida no reconocido: {nombre}")
        clave = codigo[1]
        documentos = {}
        for enlace in grupo.select(".recursos a[href]"):
            url = urljoin(URL, enlace["href"])
            formato = Path(urlsplit(url).path).suffix.lower().lstrip(".")
            recuadro = enlace.find_parent(class_="recuadro")
            etiqueta = recuadro.select_one(".titulo") if recuadro else None
            if not etiqueta or not formato:
                raise ValueError(f"Documento de {nombre} sin título o extensión: {url}")
            titulo = " ".join(etiqueta.stripped_strings)
            # La URL y su parámetro ts pueden cambiar al actualizar una publicación.
            identidad = f"{titulo.casefold()}|{formato}"
            if identidad in documentos and documentos[identidad][1] != url:
                raise ValueError(f"Enlaces ambiguos para {nombre}, {identidad}")
            documentos[identidad] = (titulo, url, formato)
        if clave in catalogo or not documentos:
            raise ValueError(f"Partida repetida o sin documentos: {nombre}")
        catalogo[clave] = (nombre, documentos)
    if not catalogo:
        raise ValueError("Catálogo vacío, se conserva el anterior")
    return catalogo
