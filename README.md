# Carga de partidas de DIPRES a MinIO

La carga publica los PDF y Excel originales del Presupuesto 2027 en el bucket
`dipres-2027`, bajo el prefijo `dipres2027-raw/`. Usa el historial SQLite de la
extracción para identificar las versiones nuevas, actualizadas o pendientes.
Comprueba el tamaño y el SHA-256 del archivo local y del objeto en MinIO antes
de registrar la versión como verificada. Un objeto ya verificado se omite en
las siguientes cargas diarias.

## Nombres en el bucket

~~~text
dipres-2027/
  dipres2027-raw/
    14250/
      <fecha>_<sha256-8>_<nombre-original>
~~~

- `dipres-2027` identifica el año presupuestario y `dipres2027-raw/` agrupa los archivos originales.
- `14250` es el PVID que DIPRES asigna a la Presidencia de la República. Cada partida usa su PVID para mantener la ruta aunque cambie el nombre visible del organismo.
- Cada archivo conserva el nombre publicado por DIPRES, precedido por la fecha de extracción en Chile y los primeros ocho caracteres de su SHA-256. Así se conservan las versiones que cambian.

## Configuración y carga inicial

Incorpora estos archivos al proyecto `dagster_test` que ya ejecuta la extracción.
Coloca `pipeline_extraccion_partidas.py` en `src/dagster_test/defs/` y conserva
`transferencia_minio.py` en `src/dagster_test/`. El flujo usa los módulos de
extracción existentes y los archivos de `data/raw/2027`, auditados en
`data/metadata/dipres_2027_extract.sqlite`.

En Windows, el script local espera `minio.exe` en
`%LOCALAPPDATA%\DagsterDipresMinIO\bin\minio.exe`. Desde la raíz del proyecto,
ejecuta en PowerShell 7

~~~powershell
uv add --requirements requirements-minio.txt
pwsh -NoProfile -File .\minio-local.ps1 -ConfigurarDagster -Cargar
~~~

El script inicia MinIO si hace falta, crea el bucket y configura una cuenta de
Dagster limitada al prefijo. El parámetro `-Cargar` verifica el inventario y
sube las versiones que falten. Las credenciales se guardan en el perfil local
de Windows.

## Flujo en Dagster

A las **06:00 de Santiago**, `extraccion_diaria_2027` actualiza el catálogo. El
sensor ejecuta las descargas por partida, espera que terminen y lanza el control
de integridad. Después ejecuta `cargar_dipres_minio`. Un enlace fallido no bloquea
la carga de las versiones válidas. Si MinIO no está disponible, las versiones
pendientes se retoman en el siguiente ciclo o al relanzar `cargar_dipres_minio`.

Mantén MinIO y el daemon de Dagster activos con la misma cuenta de Windows que
configuró la credencial local.
