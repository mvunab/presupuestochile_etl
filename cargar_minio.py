"""Crea el acceso local de Dagster o revisa el inventario completo de MinIO."""
import argparse
import os

from minio import MinioAdmin
from minio.credentials import StaticProvider

from dagster_test import transferencia_minio as minio


def credenciales_root():
    return os.environ["MINIO_ROOT_USER"], os.environ["MINIO_ROOT_PASSWORD"]


def cliente_root():
    s3 = minio.cliente(os.environ["DIPRES_MINIO_ENDPOINT"], *credenciales_root())
    if not s3.bucket_exists(minio.BUCKET):
        s3.make_bucket(minio.BUCKET)
    return s3


def configurar_dagster():
    cliente_root()  # La cuenta de Dagster recibe acceso al prefijo de un bucket existente.
    admin = MinioAdmin(
        endpoint=os.environ["DIPRES_MINIO_ENDPOINT"],
        credentials=StaticProvider(*credenciales_root()),
        region="us-east-1", secure=False, http_client=minio.conexiones_http(),
    )
    admin.policy_add(minio.POLITICA_DAGSTER, policy=minio.politica())
    admin.user_add(minio.USUARIO_DAGSTER, os.environ["DIPRES_MINIO_CLAVE_DAGSTER"])
    admin.policy_set(minio.POLITICA_DAGSTER, user=minio.USUARIO_DAGSTER)
    print(f"Cuenta {minio.USUARIO_DAGSTER} configurada para {minio.BUCKET}/{minio.PREFIJO}")


def cargar():
    resumen = minio.sincronizar(cliente_root, reverificar=True)
    print(f"s3://{minio.BUCKET}/{minio.PREFIJO} | {resumen['bytes_verificados']} bytes "
          f"| {resumen['cargados']} cargados | {resumen['existentes']} ya presentes")
    for error in resumen["errores"]:
        print(error)
    return int(bool(resumen["pendientes"]))


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--configurar-dagster", action="store_true")
    if cli.parse_args().configurar_dagster:
        configurar_dagster()
    else:
        raise SystemExit(cargar())
