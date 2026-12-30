"""Transfiere versiones auditadas a MinIO y registra su verificación en SQLite."""
import json
import os
import subprocess
from dataclasses import dataclass
from pathlib import Path

from minio import Minio
from minio.error import S3Error
from urllib3 import PoolManager, Timeout
from urllib3.exceptions import HTTPError

from dagster_test import extraccion as ex

BUCKET = f"dipres-{ex.ANIO_PRESUPUESTO}"
PREFIJO = f"dipres{ex.ANIO_PRESUPUESTO}-raw/"
DESTINO = f"s3://{BUCKET}/{PREFIJO}"
ENDPOINT = "127.0.0.1:9000"
USUARIO_DAGSTER = "dipres-dagster"
POLITICA_DAGSTER = f"dipres-carga-raw-{ex.ANIO_PRESUPUESTO}"
FORMATOS = {".pdf": "application/pdf", ".xls": "application/vnd.ms-excel"}


@dataclass(frozen=True)
class Original:
    ruta_local: str
    tamano: int
    sha256: str

    def ubicacion(self):
        ruta = (ex.DATOS / self.ruta_local).resolve(strict=True)
        relativa = ruta.relative_to((ex.DATOS / "raw" / ex.ANIO_PRESUPUESTO).resolve())
        if ruta.suffix.lower() not in FORMATOS:
            raise ValueError(f"Formato fuera del inventario PDF/XLS: {ruta}")
        with ruta.open("rb") as archivo:
            if ruta.stat().st_size != self.tamano or ex.hash_archivo(archivo) != self.sha256:
                raise ValueError(f"El original local difiere de SQLite: {ruta}")
        return ruta, PREFIJO + relativa.as_posix()


def conexiones_http():
    return PoolManager(timeout=Timeout(connect=2, read=15), retries=False)


def cliente(endpoint, usuario, clave, *, secure=False):
    return Minio(endpoint, usuario, clave, secure=secure, region="us-east-1",
                 http_client=conexiones_http())


def credencial_dagster():
    endpoint = os.environ.get("DIPRES_MINIO_ENDPOINT", ENDPOINT)
    usuario = os.environ.get("DIPRES_MINIO_ACCESS_KEY")
    clave = os.environ.get("DIPRES_MINIO_SECRET_KEY")
    tls = os.environ.get("DIPRES_MINIO_SECURE", "false").strip().lower()
    if tls not in {"true", "false"}:
        raise ValueError("DIPRES_MINIO_SECURE debe ser true o false")
    if usuario or clave:
        if not (usuario and clave):
            raise ValueError("Configura DIPRES_MINIO_ACCESS_KEY y DIPRES_MINIO_SECRET_KEY juntos")
        return cliente(endpoint, usuario, clave, secure=tls == "true")

    localappdata = os.environ.get("LOCALAPPDATA")
    if os.name != "nt" or not localappdata or endpoint != ENDPOINT or tls == "true":
        raise ValueError("Configura DIPRES_MINIO_ACCESS_KEY y DIPRES_MINIO_SECRET_KEY")
    archivo = Path(localappdata) / "DagsterDipresMinIO" / "dagster.xml"
    if not archivo.is_file():
        raise ValueError("Falta la credencial local. Ejecuta minio-local.ps1 -ConfigurarDagster.")
    # Windows descifra la credencial para la misma cuenta que ejecuta Dagster.
    entorno = dict(os.environ, DIPRES_CREDENCIAL_MINIO=str(archivo))
    comando = (
        "$ErrorActionPreference='Stop'; "
        "$c=Import-Clixml -LiteralPath $env:DIPRES_CREDENCIAL_MINIO; "
        "@{usuario=$c.UserName;clave=$c.GetNetworkCredential().Password}|ConvertTo-Json -Compress"
    )
    proceso = subprocess.run(
        ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", comando],
        capture_output=True, check=False, env=entorno, timeout=15,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    if proceso.returncode:
        raise ValueError("No pude abrir la credencial de MinIO con la cuenta actual de Windows")
    datos = json.loads(proceso.stdout)
    return cliente(ENDPOINT, datos["usuario"], datos["clave"])


def politica():
    return {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow", "Action": ["s3:ListBucket"],
                "Resource": [f"arn:aws:s3:::{BUCKET}"],
                "Condition": {"StringLike": {"s3:prefix": [f"{PREFIJO}*"]}},
            },
            {
                "Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject"],
                "Resource": [f"arn:aws:s3:::{BUCKET}/{PREFIJO}*"],
            },
        ],
    }


def inicializar_auditoria():
    with ex.conexion() as db:
        db.execute("BEGIN IMMEDIATE")
        columnas = {c["name"] for c in db.execute("PRAGMA table_info(minio_cargas)")}
        anterior = bool(columnas) and "destino" not in columnas
        if anterior:
            db.execute("ALTER TABLE minio_cargas RENAME TO minio_cargas_anteriores")
        db.execute("""
            CREATE TABLE IF NOT EXISTS minio_cargas (
                destino TEXT NOT NULL, ruta_local TEXT NOT NULL, sha256 TEXT NOT NULL,
                estado TEXT NOT NULL CHECK (estado IN ('VERIFICADO', 'ERROR')),
                fecha TEXT NOT NULL, lote_id TEXT, detalle TEXT,
                PRIMARY KEY (destino, ruta_local, sha256)
            )
        """)
        if anterior:
            db.execute("""
                INSERT INTO minio_cargas (destino, ruta_local, sha256, estado, fecha, lote_id, detalle)
                SELECT ?, ruta_local, sha256, estado, fecha, lote_id, detalle
                FROM minio_cargas_anteriores
            """, (f"s3://dipres/{PREFIJO}",))
            db.execute("DROP TABLE minio_cargas_anteriores")


def inventario(reverificar=False):
    filtro = "" if reverificar else """
        AND e.estado IN ('NUEVO', 'ACTUALIZADO')
        AND NOT EXISTS (
            SELECT 1 FROM minio_cargas m
            WHERE m.destino=? AND m.ruta_local=e.ruta_local
                AND m.sha256=e.sha256 AND m.estado='VERIFICADO'
        )
    """
    with ex.conexion() as db:
        filas = db.execute(f"""
            SELECT DISTINCT e.ruta_local, e.tamano_bytes, e.sha256
            FROM extraction_log e
            WHERE e.estado IN ('NUEVO', 'ACTUALIZADO', 'SIN_CAMBIOS') {filtro}
            ORDER BY e.ruta_local
        """, () if reverificar else (DESTINO,)).fetchall()
    return [Original(*fila) for fila in filas]


def registrar(original, lote, error=None):
    with ex.conexion() as db:
        db.execute("""
            INSERT INTO minio_cargas (destino, ruta_local, sha256, estado, fecha, lote_id, detalle)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (destino, ruta_local, sha256) DO UPDATE SET
                estado=excluded.estado, fecha=excluded.fecha, lote_id=excluded.lote_id,
                detalle=excluded.detalle
        """, (DESTINO, original.ruta_local, original.sha256, "ERROR" if error else "VERIFICADO",
              ex.ahora(), lote, error))


def subir(s3, original):
    ruta, clave = original.ubicacion()
    opciones = {"prefix": clave, "recursive": True, "extra_query_params": {"max-keys": "1"}}
    existente = next(s3.list_objects(BUCKET, **opciones), None)
    cargado = existente is None or existente.object_name != clave
    if cargado:
        s3.fput_object(
            BUCKET, clave, str(ruta), content_type=FORMATOS[ruta.suffix.lower()],
            metadata={"sha256": original.sha256},
        )
    if s3.stat_object(BUCKET, clave).size != original.tamano:
        raise ValueError(f"El objeto {clave} difiere en tamaño del original")
    respuesta = s3.get_object(BUCKET, clave)
    try:
        if ex.hash_archivo(respuesta) != original.sha256:
            raise ValueError(f"El objeto {clave} difiere en SHA-256 del original")
    finally:
        respuesta.close()
        respuesta.release_conn()
    return cargado


def sincronizar(crear_cliente=None, *, lote=None, reverificar=False):
    if not ex.base().is_file():
        raise ValueError("No existe el historial SQLite de extracción")
    inicializar_auditoria()
    originales = inventario(reverificar=reverificar)
    resumen = {"cargados": 0, "existentes": 0, "bytes_verificados": 0,
               "pendientes": len(originales), "errores": []}
    if not originales:
        return resumen

    s3 = (crear_cliente or credencial_dagster)()
    for original in originales:
        try:
            cargado = subir(s3, original)
        except (ValueError, OSError, S3Error, HTTPError) as error:
            detalle = f"{original.ruta_local} | {type(error).__name__}: {error}"
            registrar(original, lote, detalle)
            resumen["errores"].append(detalle)
            if isinstance(error, HTTPError):
                break  # Las versiones restantes siguen pendientes en el historial.
            continue
        registrar(original, lote)
        resumen["cargados" if cargado else "existentes"] += 1
        resumen["bytes_verificados"] += original.tamano
        resumen["pendientes"] -= 1
    return resumen
