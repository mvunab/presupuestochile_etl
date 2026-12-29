"""Extracción diaria del nivel Partida de la Ley de Presupuestos 2027."""
import sqlite3

import dagster as dg
import requests

from dagster_test import extraccion as ex
from dagster_test import fuente_dipres as dipres
from dagster_test import transferencia_minio as minio

partidas_2027 = dg.DynamicPartitionsDefinition(name="partidas_2027")
MAX_DESCARGAS_DIARIAS = 3
LOTE = "dipres/lote"
CLAVE = "dipres/partida"
ORIGEN = "dipres/origen"
DIARIO = "diario"


def registrar_nombres(instancia, organismos):
    """Conserva los PVID en SQLite y usa nombres legibles en la selección de particiones."""
    actuales = set(instancia.get_dynamic_partitions(partidas_2027.name))
    faltantes = set(organismos) - actuales
    if faltantes:
        instancia.add_dynamic_partitions(partidas_2027.name, sorted(faltantes))
    # Retirar las antiguas claves numéricas del selector conserva los eventos y archivos.
    for anterior in actuales.intersection(organismos.values()):
        instancia.delete_dynamic_partition(partidas_2027.name, anterior)


@dg.asset(group_name="dipres_2027", description="Inventario vigente de la pestaña Partida.")
def dipres_partidas_catalog(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    with requests.Session() as sesion:
        catalogo = dipres.descubrir(dipres.obtener(sesion, dipres.URL).content)
    ex.guardar_catalogo(catalogo, context.run.run_id)
    registrar_nombres(context.instance, ex.organismos(context.run.run_id))
    total = sum(len(documentos) for _, documentos in catalogo.values())
    context.log.info("DIPRES publicó %d partidas y %d archivos", len(catalogo), total)
    return dg.MaterializeResult(metadata={
        "partidas": len(catalogo), "documentos": total, "fuente": dg.MetadataValue.url(dipres.URL),
        "lote_id": context.run.run_id,
        "organismos": dg.MetadataValue.json({k: v[0] for k, v in catalogo.items()}),
    })


def extraer_organismo(context, sesion, clave, nombre):
    documentos = ex.documentos_de(clave, context.run.tags.get(LOTE))
    if not documentos or documentos[0]["partida_nombre"] != nombre:
        raise dg.Failure(f"{nombre} no está en el catálogo vigente. Recarga las definiciones.")
    context.log.info("Extrayendo %s (%d archivos)", nombre, len(documentos))
    filas = [ex.extraer(sesion, doc, context.run.run_id) for doc in documentos]
    errores = [
        f'{f["url_documento"]}: {f["error_detalle"]}' for f in filas if f["error_detalle"]
    ]
    for error in errores:
        context.log.error(error)
    metadata = {
        "partida_id": clave,
        "partida_nombre": nombre,
        "carpeta": dg.MetadataValue.path(ex.DATOS / ex.ruta_partida(documentos[0]).parent),
        "archivos": dg.MetadataValue.json([f["ruta_partida"] for f in filas if f["ruta_partida"]]),
        "documentos": len(filas),
        "tamano_bytes": sum(f["tamano_bytes"] for f in filas),
        "tiempo_segundos": sum(f["tiempo_segundos"] for f in filas),
        "detalle": dg.MetadataValue.json(filas),
        **{k: dg.MetadataValue.json({f["documento_id"]: f[k] for f in filas})
           for k in ("estado", "sha256", "http_status")},
    }
    return metadata, errores


@dg.asset(group_name="dipres_2027", deps=[dipres_partidas_catalog], partitions_def=partidas_2027)
def raw_partida_file(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Elige un organismo por nombre para descargar sus PDF y Excel."""
    nombre = context.partition_key
    clave = ex.organismos().get(nombre)
    if not clave:
        raise dg.Failure(f"Partida fuera del catálogo vigente: {nombre}")
    with requests.Session() as sesion:
        metadata, errores = extraer_organismo(context, sesion, clave, nombre)
    if not errores and nombre in ORGANISMOS:
        context.log_event(dg.AssetMaterialization(asset_key=dg.AssetKey(nombre), metadata=metadata))
    return dg.MaterializeResult(metadata=metadata)


@dg.asset_check(asset=raw_partida_file, partitions_def=partidas_2027)
def check_archivo_valido(context: dg.AssetCheckExecutionContext) -> dg.AssetCheckResult:
    # Si se ejecuta solo el check, revisar la última descarga de cada documento.
    run_id = context.run.run_id if raw_partida_file.key in context.op_execution_context.selected_asset_keys else None
    clave = ex.organismos().get(context.partition_key)
    filas = ex.resultados(clave=clave, run_id=run_id) if clave else []
    fallos = ex.anomalias(filas)
    return dg.AssetCheckResult(
        passed=bool(filas) and not fallos,
        metadata={"archivos": len(filas), "fallos": dg.MetadataValue.json(fallos)},
    )


@dg.asset_check(asset=dipres_partidas_catalog)
def check_integridad_catalogo(context: dg.AssetCheckExecutionContext) -> dg.AssetCheckResult:
    """Contrasta la cobertura histórica y la completitud de la última tanda."""
    cobertura = dict(ex.cobertura())
    filas = ex.resultados(lote=context.run.tags.get(LOTE))
    fallos = ex.anomalias(filas)
    return dg.AssetCheckResult(
        passed=0 < cobertura["total"] == cobertura["con_exito"] and not fallos,
        metadata={**cobertura, "documentos": len(filas), "fallos": dg.MetadataValue.json(fallos)},
    )


# Dagster exige identificadores técnicos para las salidas de un op. Las claves
# de asset admiten el nombre completo, con acentos y espacios, en el catálogo.
# La carga de definiciones lee únicamente SQLite, sin peticiones a DIPRES.
ORGANISMOS = ex.organismos()
if ORGANISMOS:
    @dg.multi_asset(
        name="extraer_por_organismo",
        can_subset=True,
        deps=[dipres_partidas_catalog],
        outs={
            f"partida_{clave}": dg.AssetOut(
                key=dg.AssetKey(nombre), group_name="partidas_2027",
                description=f"{nombre} · Presupuesto 2027. Extrae PDF y Excel de todas las monedas.",
                dagster_type=dg.Nothing, is_required=False,
            )
            for nombre, clave in ORGANISMOS.items()
        },
    )
    def extraer_por_organismo(context: dg.AssetExecutionContext):
        """Materializa únicamente los organismos seleccionados en el catálogo de Dagster."""
        vigentes = ex.organismos()
        registrar_nombres(context.instance, vigentes)
        errores = []
        with requests.Session() as sesion:
            for key in sorted(context.selected_asset_keys, key=lambda k: k.path):
                nombre = key.path[0]
                clave = ORGANISMOS[nombre]
                try:
                    metadata, problemas = extraer_organismo(context, sesion, clave, nombre)
                except (dg.Failure, OSError, sqlite3.Error) as error:
                    context.log.error("Falló %s: %s", nombre, error)
                    errores.append(f"{nombre}: {error}")
                    continue
                if problemas:
                    errores.extend(problemas)
                    continue
                context.log_event(dg.AssetMaterialization(
                    asset_key=raw_partida_file.key, partition=nombre, metadata=metadata,
                ))
                yield dg.Output(None, output_name=f"partida_{clave}", metadata=metadata)
        if errores:
            raise dg.Failure("Partidas con errores", metadata={"errores": dg.MetadataValue.json(errores)})

    extraer_todas_las_partidas_2027 = dg.define_asset_job(
        "extraer_todas_las_partidas_2027",
        description="Descarga todos los PDF y Excel del catálogo en una sola ejecución.",
        selection=dg.AssetSelection.groups("partidas_2027"),
        executor_def=dg.in_process_executor,
    )


# La comprobación global se lanza al terminar las particiones, nunca al crear el catálogo.
catalogar_partidas_2027 = dg.define_asset_job(
    "catalogar_partidas_2027",
    selection=dg.AssetSelection.assets(dipres_partidas_catalog).without_checks(),
    executor_def=dg.in_process_executor,
)
descargar_partida_2027 = dg.define_asset_job(
    "descargar_partida_2027", selection=dg.AssetSelection.assets(raw_partida_file),
    executor_def=dg.in_process_executor,
)
verificar_partidas_2027 = dg.define_asset_job(
    "verificar_partidas_2027", selection=dg.AssetSelection.checks(check_integridad_catalogo),
    executor_def=dg.in_process_executor,
)


@dg.op
def sincronizar_minio(context: dg.OpExecutionContext):
    resumen = minio.sincronizar(lote=context.run.tags.get(LOTE))
    metadata = {
        **resumen, "destino": minio.DESTINO,
        "errores": dg.MetadataValue.json(resumen["errores"]),
    }
    if resumen["pendientes"]:
        raise dg.Failure("Quedan versiones pendientes de verificar en MinIO", metadata=metadata)
    context.add_output_metadata(metadata)
    context.log.info(
        "MinIO: %d cargados, %d ya presentes", resumen["cargados"], resumen["existentes"],
    )


@dg.job(executor_def=dg.in_process_executor)
def cargar_dipres_minio():
    """Publica en MinIO versiones nuevas, actualizadas y pendientes."""
    sincronizar_minio()


extraccion_diaria_2027 = dg.ScheduleDefinition(
    name="extraccion_diaria_2027", job=catalogar_partidas_2027,
    cron_schedule="0 6 * * *", execution_timezone=ex.ZONA,
    default_status=dg.DefaultScheduleStatus.RUNNING,
    tags={ORIGEN: DIARIO},
)


def solicitud(lote, clave=None):
    tags = {LOTE: lote}
    if clave:
        tags[CLAVE] = clave
    return dg.RunRequest(
        job_name=descargar_partida_2027.name if clave else verificar_partidas_2027.name,
        partition_key=clave, run_key=f"{lote}/{clave or 'integridad'}", tags=tags,
    )


@dg.sensor(
    jobs=[descargar_partida_2027, verificar_partidas_2027, cargar_dipres_minio],
    minimum_interval_seconds=15, default_status=dg.DefaultSensorStatus.RUNNING,
    description="Termina las partidas, evalúa el catálogo y publica el lote diario en MinIO.",
)
def sensor_partidas_2027(context: dg.SensorEvaluationContext):
    # Una instancia temporal recién iniciada aún no tiene claves dinámicas.
    if not context.instance.get_dynamic_partitions(partidas_2027.name):
        registrar_nombres(context.instance, ex.organismos())
    # También admitir la materialización directa del catálogo desde la interfaz.
    evento = context.instance.get_latest_materialization_event(dipres_partidas_catalog.key)
    if not evento or evento.run_id == context.cursor:
        return dg.SkipReason("Sin catálogo nuevo para procesar")
    lote = evento.run_id
    corrida = context.instance.get_run_by_id(lote)
    if not corrida or corrida.status != dg.DagsterRunStatus.SUCCESS:
        return dg.SkipReason("El catálogo aún no ha terminado correctamente")
    if corrida.tags.get("dipres/cli"):
        return dg.SkipReason("El script local gestiona las descargas de este catálogo")
    claves = ex.partidas(lote)
    if not claves:
        return dg.SkipReason("Catálogo reemplazado por otra ejecución")
    corridas = context.instance.get_runs(filters=dg.RunsFilter(
        job_name=descargar_partida_2027.name, tags={LOTE: lote},
    ))
    enviadas = {r.tags.get(CLAVE) for r in corridas}
    pendientes = [c for c in claves if c not in enviadas]
    activas = sum(not r.is_finished for r in corridas)
    if pendientes or activas:
        return [solicitud(lote, c) for c in pendientes[:max(0, MAX_DESCARGAS_DIARIAS - activas)]]
    if corrida.tags.get(ORIGEN) == DIARIO:
        controles = context.instance.get_runs(filters=dg.RunsFilter(
            job_name=verificar_partidas_2027.name, tags={LOTE: lote},
        ), limit=1)
        if not controles:
            return [solicitud(lote)]
        if not controles[0].is_finished:
            return dg.SkipReason("Esperando la verificación del catálogo")
        context.update_cursor(lote)
        return [dg.RunRequest(
            job_name=cargar_dipres_minio.name, run_key=f"{lote}/minio", tags={LOTE: lote},
        )]
    context.update_cursor(lote)
    return [solicitud(lote)]
