"""Descubrimiento, almacenamiento de originales y auditoría de DIPRES 2027."""
import hashlib
import io
import logging
import os
import re
import shutil
import sqlite3
import tempfile
import time
from contextlib import closing, contextmanager
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

import olefile
import requests
from dagster_test.fuente_dipres import HOST, TAMANO_BLOQUE, URL, descubrir, obtener

ANIO_PRESUPUESTO = "2027"
DATOS = Path(os.environ.get(
    "DIPRES_DATOS_DIR", Path(__file__).resolve().parents[2] / "data",
)).resolve()
ZONA = "America/Santiago"
LOG = logging.getLogger(__name__)
ESTADOS = ("NUEVO", "ACTUALIZADO", "SIN_CAMBIOS", "ERROR")


def ahora():
    return datetime.now(ZoneInfo(ZONA)).isoformat(timespec="seconds")


def base():
    return DATOS / "metadata" / f"dipres_{ANIO_PRESUPUESTO}_extract.sqlite"


@contextmanager
def conexion():
    with closing(sqlite3.connect(base(), timeout=30)) as db, db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        yield db


def iniciar():
    base().parent.mkdir(parents=True, exist_ok=True)
    (DATOS / "raw" / ANIO_PRESUPUESTO).mkdir(parents=True, exist_ok=True)
    with conexion() as db:
        db.executescript("""
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS partidas_catalog (
                partida_id TEXT PRIMARY KEY, partida_nombre TEXT NOT NULL,
                url_documento TEXT NOT NULL, formato_archivo TEXT NOT NULL,
                seccion TEXT NOT NULL, ultima_deteccion TEXT NOT NULL,
                lote_id TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS documentos_catalog (
                partida_id TEXT REFERENCES partidas_catalog ON DELETE CASCADE,
                documento_id TEXT NOT NULL, titulo TEXT NOT NULL,
                url_documento TEXT NOT NULL, formato_archivo TEXT NOT NULL,
                PRIMARY KEY(partida_id, documento_id)
            );
            CREATE TABLE IF NOT EXISTS extraction_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT NOT NULL,
                lote_id TEXT NOT NULL, partida_id TEXT NOT NULL, documento_id TEXT NOT NULL,
                url_documento TEXT NOT NULL, fecha_extraccion TEXT NOT NULL,
                http_status INTEGER, sha256 TEXT, tamano_bytes INTEGER NOT NULL,
                ruta_local TEXT, estado TEXT NOT NULL
                    CHECK(estado IN ('NUEVO','ACTUALIZADO','SIN_CAMBIOS','ERROR')),
                tiempo_segundos REAL NOT NULL, error_detalle TEXT
            );
            CREATE INDEX IF NOT EXISTS por_documento
                ON extraction_log(partida_id, documento_id, id);
            CREATE INDEX IF NOT EXISTS por_lote ON extraction_log(lote_id, partida_id);
        """)


def guardar_catalogo(catalogo, lote):
    iniciar()
    fecha = ahora()
    partidas_nuevas, documentos_nuevos = [], []
    for clave, (nombre, documentos) in catalogo.items():
        _, url, formato = next(iter(documentos.values()))
        partidas_nuevas.append((clave, nombre, url, formato, "ley_partida", fecha, lote))
        documentos_nuevos.extend((clave, identidad, *datos) for identidad, datos in documentos.items())
    with conexion() as db:
        # El inventario vigente cambia en una sola transacción.
        db.execute("DELETE FROM partidas_catalog")
        db.executemany("INSERT INTO partidas_catalog VALUES (?,?,?,?,?,?,?)", partidas_nuevas)
        db.executemany("INSERT INTO documentos_catalog VALUES (?,?,?,?,?)", documentos_nuevos)


def organismos(lote=None):
    """Relaciona los nombres visibles en Dagster con los PVID del historial."""
    if not base().is_file():
        return {}
    with conexion() as db:
        filas = db.execute("""
            SELECT partida_nombre, partida_id FROM partidas_catalog
            WHERE (? IS NULL OR lote_id=?) ORDER BY partida_nombre
        """, (lote, lote)).fetchall()
    if len(dict(filas)) != len(filas):
        raise ValueError("El catálogo contiene organismos con el mismo nombre")
    return dict(filas)


def partidas(lote):
    return list(organismos(lote))


def documentos_de(clave, lote=None):
    with conexion() as db:
        return db.execute("""
            SELECT d.*, p.lote_id, p.partida_nombre FROM documentos_catalog d
            JOIN partidas_catalog p USING(partida_id)
            WHERE partida_id=? AND (? IS NULL OR p.lote_id=?)
            ORDER BY documento_id
        """, (clave, lote, lote)).fetchall()


def validar(datos, formato):
    validar_archivo(io.BytesIO(datos), formato, len(datos))


def validar_archivo(archivo, formato, tamano):
    if not tamano:
        raise ValueError("Archivo vacío")
    archivo.seek(0)
    cabecera = archivo.read(8)
    archivo.seek(0)
    if formato == "pdf" and cabecera.startswith(b"%PDF-"):
        archivo.seek(max(0, tamano - 1024))
        if b"%%EOF" in archivo.read(1024):
            return
    if formato == "xls" and cabecera == olefile.MAGIC:
        with olefile.OleFileIO(archivo) as libro:
            if libro.exists("Workbook") or libro.exists("Book"):
                return
    raise ValueError(f"El contenido no corresponde a un archivo {formato} válido")


def hash_datos(datos):
    return hashlib.sha256(datos).hexdigest()


def hash_archivo(archivo):
    huella = hashlib.sha256()
    for bloque in iter(lambda: archivo.read(TAMANO_BLOQUE), b""):
        huella.update(bloque)
    return huella.hexdigest()


def revisar_archivo(fila):
    """Se usa también para detectar alteraciones posteriores a la descarga."""
    try:
        ruta = DATOS / fila["ruta_local"]
        tamano = ruta.stat().st_size
        if tamano != fila["tamano_bytes"]:
            return "Tamaño distinto del registrado"
        with ruta.open("rb") as archivo:
            if hash_archivo(archivo) != fila["sha256"]:
                return "SHA-256 distinto del registrado"
    except (OSError, TypeError, ValueError) as error:
        return str(error)
    return None


def ruta_partida(fila):
    """Entrega legible para Windows, independiente del almacén de versiones."""
    def limpiar(texto):
        nombre = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "-", texto).strip(" .")
        if not nombre:
            raise ValueError("Nombre de partida o documento vacío")
        return nombre

    nombre = limpiar(fila["partida_nombre"])
    titulo = limpiar(fila["titulo"]).replace("[", "(").replace("]", ")")
    return Path("partidas", ANIO_PRESUPUESTO, nombre, f"{nombre} - {titulo}.{fila['formato_archivo']}")


def escribir_atomico(ruta, origen):
    ruta.parent.mkdir(parents=True, exist_ok=True)
    temporal = None
    try:
        with tempfile.NamedTemporaryFile(dir=ruta.parent, delete=False) as archivo:
            temporal = Path(archivo.name)
            origen.seek(0)
            shutil.copyfileobj(origen, archivo, length=TAMANO_BLOQUE)
        os.replace(temporal, ruta)
    finally:
        if temporal:
            temporal.unlink(missing_ok=True)


def publicar_partida(fila, origen):
    # Copia independiente para que editar el Excel no altere el original auditado.
    ruta = DATOS / ruta_partida(fila)
    if revisar_archivo(dict(fila, ruta_local=ruta)):
        escribir_atomico(ruta, origen)
    return ruta.relative_to(DATOS).as_posix()


def guardar_version(db, fila, origen):
    anterior = db.execute("""
        SELECT * FROM extraction_log
        WHERE partida_id=:partida_id AND documento_id=:documento_id AND estado!='ERROR'
        ORDER BY id DESC LIMIT 1
    """, fila).fetchone()
    igual = anterior and anterior["sha256"] == fila["sha256"]
    if igual and not revisar_archivo(anterior):
        return "SIN_CAMBIOS", anterior["ruta_local"]
    nombre = Path(urlsplit(fila["url_documento"]).path).name
    carpeta = DATOS / "raw" / ANIO_PRESUPUESTO / fila["partida_id"]
    ruta = carpeta / f"{fila['fecha_extraccion'][:10]}_{fila['sha256'][:8]}_{nombre}"
    if igual:  # Restaurar la versión perdida o dañada sin crear otra copia.
        ruta = DATOS / anterior["ruta_local"]
    escribir_atomico(ruta, origen)
    return ("ACTUALIZADO" if anterior else "NUEVO"), ruta.relative_to(DATOS).as_posix()


def confirmar_documento_vigente(db, fila):
    vigente = db.execute("""
        SELECT d.url_documento, p.partida_nombre
        FROM documentos_catalog d JOIN partidas_catalog p USING(partida_id)
        WHERE d.partida_id=:partida_id AND d.documento_id=:documento_id
    """, fila).fetchone()
    if not vigente or tuple(vigente) != (fila["url_documento"], fila["partida_nombre"]):
        raise ValueError("DIPRES cambió este enlace o partida durante la descarga")


def extraer(sesion, documento, run_id):
    inicio = time.perf_counter()
    fila = dict(documento, run_id=run_id, fecha_extraccion=ahora(), http_status=None,
                sha256=None, tamano_bytes=0, ruta_local=None, ruta_partida=None, estado="ERROR", error_detalle=None)
    with conexion() as db:
        try:
            url = urlsplit(fila["url_documento"])
            if (url.scheme, url.hostname) != ("https", HOST):
                raise ValueError("Enlace fuera del dominio HTTPS de DIPRES")
            with tempfile.TemporaryFile(dir=base().parent) as temporal:
                tamano, huella = obtener(sesion, fila["url_documento"], destino=temporal)
                fila.update(http_status=200, tamano_bytes=tamano, sha256=huella)
                validar_archivo(temporal, fila["formato_archivo"], tamano)
                # La descarga no retiene el bloqueo de escritura de SQLite.
                db.execute("BEGIN IMMEDIATE")
                confirmar_documento_vigente(db, fila)
                estado, fila["ruta_local"] = guardar_version(db, fila, temporal)
                fila["ruta_partida"] = publicar_partida(fila, temporal)
                fila["estado"] = estado
        except Exception as error:
            if isinstance(error, requests.RequestException) and error.response is not None:
                fila["http_status"] = error.response.status_code
            fila["error_detalle"] = f"{type(error).__name__}: {error}"
        fila["tiempo_segundos"] = round(time.perf_counter() - inicio, 4)
        db.execute("""
            INSERT INTO extraction_log (
                run_id, lote_id, partida_id, documento_id, url_documento, fecha_extraccion,
                http_status, sha256, tamano_bytes, ruta_local, estado, tiempo_segundos, error_detalle
            ) VALUES (
                :run_id, :lote_id, :partida_id, :documento_id, :url_documento, :fecha_extraccion,
                :http_status, :sha256, :tamano_bytes, :ruta_local, :estado, :tiempo_segundos, :error_detalle
            )
        """, fila)
    LOG.log(logging.ERROR if fila["error_detalle"] else logging.INFO,
            "Extracción DIPRES %s %s %s", fila["partida_id"], fila["documento_id"],
            fila["estado"], extra={"extraccion": fila})
    return fila


def resultados(clave=None, lote=None, run_id=None):
    """Incluye documentos pendientes. Sin filtros se toma su último intento."""
    with conexion() as db:
        return db.execute("""
            SELECT d.partida_id, p.partida_nombre, d.titulo, d.formato_archivo,
                   d.documento_id, d.url_documento AS origen,
                   l.estado, l.tamano_bytes, l.sha256, l.tiempo_segundos,
                   l.error_detalle, l.ruta_local, l.http_status
            FROM documentos_catalog d JOIN partidas_catalog p USING(partida_id)
            LEFT JOIN extraction_log l ON l.id=(
                SELECT MAX(x.id) FROM extraction_log x WHERE x.partida_id=d.partida_id
                AND x.documento_id=d.documento_id AND (:lote IS NULL OR x.lote_id=:lote)
                AND (:run IS NULL OR x.run_id=:run)
            )
            WHERE (:clave IS NULL OR d.partida_id=:clave)
            ORDER BY d.partida_id, d.documento_id
        """, {"clave": clave, "lote": lote, "run": run_id}).fetchall()


def anomalias(filas):
    problemas = []
    for fila in filas:
        detalle = fila["error_detalle"] or (
            revisar_archivo(fila) if fila["estado"] else "Sin intento de descarga"
        )
        if not detalle:
            entrega = ruta_partida(fila)
            detalle = revisar_archivo(dict(fila, ruta_local=entrega))
            if detalle:
                detalle = f"{entrega} - {detalle}"
        if detalle:
            problemas.append(f"{fila['partida_id']} {fila['origen']} - {detalle}")
    return problemas


def cobertura():
    with conexion() as db:
        return db.execute("""
            SELECT COUNT(*) AS total, COUNT(ok.partida_id) AS con_exito
            FROM partidas_catalog LEFT JOIN (
                SELECT DISTINCT partida_id FROM extraction_log WHERE estado != 'ERROR'
            ) ok USING(partida_id)
        """).fetchone()
