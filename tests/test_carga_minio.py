import io
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import requests
from urllib3.exceptions import NewConnectionError

from dagster_test import extraccion as ex
from dagster_test import transferencia_minio as minio

PDF = b"%PDF-1.7\nprueba\n%%EOF"
CATALOGO = {
    "77": ("Organismo", {
        "pesos|pdf": ("Pesos", "https://www.dipres.gob.cl/597/a.pdf?ts=1", "pdf"),
    }),
}


def respuesta(datos):
    r = requests.Response()
    r.status_code = 200
    r._content = datos
    r._content_consumed = True
    return r


class RespuestaS3(io.BytesIO):
    def release_conn(self):
        pass


class TestCargaMinio(unittest.TestCase):
    def setUp(self):
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.object(ex, "DATOS", Path(tmp)))
        ex.guardar_catalogo(CATALOGO, "lote")
        self.doc = ex.documentos_de("77")[0]
        self.objetos = {}
        self.s3 = Mock()
        self.s3.list_objects.side_effect = lambda _, prefix, **_opciones: iter(
            SimpleNamespace(object_name=k) for k in sorted(self.objetos) if k.startswith(prefix)
        )
        self.s3.fput_object.side_effect = lambda _, clave, ruta, **_opciones: self.objetos.update(
            {clave: Path(ruta).read_bytes()}
        )
        self.s3.stat_object.side_effect = lambda _, clave: SimpleNamespace(size=len(self.objetos[clave]))
        self.s3.get_object.side_effect = lambda _, clave: RespuestaS3(self.objetos[clave])
        self.cliente = Mock(return_value=self.s3)

    def extraer(self, datos):
        sesion = Mock()
        sesion.get.return_value = respuesta(datos)
        return ex.extraer(sesion, self.doc, "run")

    def test_nuevo_actualizado_y_sin_cambios(self):
        self.assertEqual(self.extraer(PDF)["estado"], "NUEVO")
        self.assertEqual(minio.sincronizar(self.cliente)["cargados"], 1)
        actualizado = PDF.replace(b"prueba", b"edicion")
        self.assertEqual(self.extraer(actualizado)["estado"], "ACTUALIZADO")
        self.assertEqual(minio.sincronizar(self.cliente)["cargados"], 1)
        self.assertEqual(set(self.objetos.values()), {PDF, actualizado})
        self.assertEqual(self.extraer(actualizado)["estado"], "SIN_CAMBIOS")
        self.cliente.reset_mock()
        self.assertEqual(minio.sincronizar(self.cliente)["cargados"], 0)
        self.cliente.assert_not_called()

    def test_caida_y_reintento_aunque_dipres_no_cambie(self):
        self.extraer(PDF)
        listar = self.s3.list_objects.side_effect
        self.s3.list_objects.side_effect = NewConnectionError(None, "Sin conexión")
        fallido = minio.sincronizar(self.cliente)
        self.s3.list_objects.side_effect = listar
        self.assertEqual(fallido["pendientes"], 1)
        self.assertEqual(len(fallido["errores"]), 1)
        with ex.conexion() as db:
            self.assertEqual(db.execute("SELECT estado FROM minio_cargas").fetchone()[0], "ERROR")
        self.assertEqual(self.extraer(PDF)["estado"], "SIN_CAMBIOS")
        nuevo = minio.sincronizar(self.cliente)
        self.assertEqual((nuevo["cargados"], nuevo["pendientes"]), (1, 0))
        with ex.conexion() as db:
            self.assertEqual(db.execute("SELECT estado FROM minio_cargas").fetchone()[0], "VERIFICADO")

    def test_verificacion_del_bucket_anterior_no_omite_el_bucket_anual(self):
        fila = self.extraer(PDF)
        with ex.conexion() as db:
            db.execute("""
                CREATE TABLE minio_cargas (
                    ruta_local TEXT NOT NULL, sha256 TEXT NOT NULL, estado TEXT NOT NULL,
                    fecha TEXT NOT NULL, lote_id TEXT, detalle TEXT,
                    PRIMARY KEY (ruta_local, sha256)
                )
            """)
            db.execute("""
                INSERT INTO minio_cargas VALUES (?, ?, 'VERIFICADO', ?, 'original', NULL)
            """, (fila["ruta_local"], fila["sha256"], ex.ahora()))

        self.assertEqual(minio.sincronizar(self.cliente)["cargados"], 1)
        self.assertEqual(self.s3.fput_object.call_args.args[0], "dipres-2027")
        self.assertEqual(minio.sincronizar(self.cliente)["cargados"], 0)
        with ex.conexion() as db:
            destinos = {r["destino"] for r in db.execute("SELECT destino FROM minio_cargas")}
        self.assertEqual(destinos, {"s3://dipres/dipres2027-raw/", "s3://dipres-2027/dipres2027-raw/"})

    def test_credencial_de_contenedor_usa_endpoint_y_tls_configurados(self):
        entorno = {
            "DIPRES_MINIO_ENDPOINT": "minio:9000",
            "DIPRES_MINIO_ACCESS_KEY": "usuario-prueba",
            "DIPRES_MINIO_SECRET_KEY": "clave-simulada",
            "DIPRES_MINIO_SECURE": "true",
        }
        with patch.dict(os.environ, entorno, clear=True), patch.object(minio, "cliente") as cliente:
            resultado = minio.credencial_dagster()
        self.assertIs(resultado, cliente.return_value)
        cliente.assert_called_once_with("minio:9000", "usuario-prueba", "clave-simulada", secure=True)

    def test_credencial_de_contenedor_incompleta_falla_antes_de_conectar(self):
        with patch.dict(os.environ, {"DIPRES_MINIO_ACCESS_KEY": "usuario-prueba"}, clear=True):
            with self.assertRaisesRegex(ValueError, "ACCESS_KEY y DIPRES_MINIO_SECRET_KEY"):
                minio.credencial_dagster()

    def test_endpoint_externo_requiere_credencial_explicita(self):
        with patch.dict(os.environ, {"DIPRES_MINIO_ENDPOINT": "minio:9000"}, clear=True):
            with patch.object(minio.subprocess, "run") as abrir_credencial:
                with self.assertRaisesRegex(ValueError, "DIPRES_MINIO_ACCESS_KEY"):
                    minio.credencial_dagster()
                abrir_credencial.assert_not_called()
