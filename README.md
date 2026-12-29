# Partidas de DIPRES 2027 en Dagster y MinIO

Implementé el flujo que descarga los PDF y Excel del Presupuesto 2027, guarda
los originales y los publica en MinIO. En la carga inicial verifiqué **72
archivos de 33 partidas**. Cada partida puede traer varios documentos, por
ejemplo un par PDF y Excel en pesos y otro en dólares.

## Qué pasa con una partida

1. **Dagster descubre y descarga.** A las 06:00 de Santiago, el flujo revisa el
   catálogo de DIPRES y guarda los enlaces directos. Dagster ejecuta la
   extracción de cada partida por separado, con hasta tres partidas en paralelo. Los originales se guardan en `data/raw/2027/`.
2. **SQLite registra lo ocurrido.** La base local
   `data/metadata/dipres_2027_extract.sqlite` sirve de historial auxiliar.
   Guarda el catálogo, la ruta de cada versión y su huella SHA-256, que permite
   detectar si cambió el contenido. Registra qué archivos son nuevos, cuáles
   cambiaron, quedaron iguales o fallaron. Los PDF y Excel se guardan como archivos.
3. **Dagster publica los originales en MinIO.** Al terminar las extracciones,
   Dagster ejecuta el control de integridad y luego el job `cargar_dipres_minio`.
   Este job sube las versiones nuevas o que cambiaron y recupera las cargas
   pendientes. Comprueba tamaño y SHA-256 en MinIO y registra el resultado en
   la tabla `minio_cargas` de SQLite. Así evita duplicados. Si falla el enlace de
   una partida, las versiones válidas de las demás pueden seguir su curso.

## Cómo se organizan los archivos en MinIO

Cada original queda en `dipres-2027/dipres2027-raw/<PVID>/<archivo>`.
`dipres-2027` identifica el año y `dipres2027-raw` agrupa los originales.
El PVID es el identificador que DIPRES usa para cada partida. Por ejemplo,
`14250` corresponde a Presidencia de la República. La fecha y los primeros ocho
caracteres del SHA-256 preceden al nombre original del archivo para que podamos
conservar distintas versiones de un mismo documento.

## Qué hace cada archivo

| Archivo | Función |
| --- | --- |
| [`pipeline_extraccion_partidas.py`](pipeline_extraccion_partidas.py) | Define el flujo de Dagster y lanza la publicación en MinIO al cerrar el lote diario. |
| [`src/dagster_test/transferencia_minio.py`](src/dagster_test/transferencia_minio.py) | Lee el historial SQLite, elige qué versiones publicar y verifica las copias en MinIO. |
| [`cargar_minio.py`](cargar_minio.py) | Permite hacer la carga inicial o revisar el inventario manualmente. También configura el acceso de Dagster al bucket. |
| [`minio-local.ps1`](minio-local.ps1) | Inicia MinIO en Windows y usa las credenciales guardadas en el perfil local. |
| [`requirements-minio.txt`](requirements-minio.txt) | Enumera las dependencias de Python para la subida. |
| [`tests/test_carga_minio.py`](tests/test_carga_minio.py) | Comprueba la subida de versiones nuevas y modificadas, la ausencia de duplicados y la recuperación de cargas pendientes. |

Estos archivos se incorporan al proyecto de extracción `dagster_test`.
El pipeline vive en `src/dagster_test/defs/` cuando se integra al proyecto y
usa los módulos de extracción y el historial SQLite compartido con la subida.

## Cómo seguirá el flujo por partida

Hoy la unidad de extracción es la **partida**. Los originales quedan
identificados por PVID y versión en MinIO. La siguiente etapa es dar a cada
partida su propia transformación y su propia carga de datos procesados.
Usaremos el PVID para ubicar la entrada y la versión para decidir qué se vuelve
a procesar. Así podremos trabajar en paralelo y reintentar solo la partida que falle.
