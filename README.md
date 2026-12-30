# Presupuestos Chile 2027: Docker, Dagster y MinIO

Este repositorio contiene un flujo ETL para descargar y almacenar los documentos oficiales del Presupuesto 2027 publicados por la Dirección de Presupuestos de Chile (DIPRES).

Esta rama incorpora la Dockerización del proyecto mediante Docker Compose, separando los servicios de Dagster y MinIO, configurando sus credenciales y manteniendo los datos persistentes mediante volúmenes de Docker.

# PARTE 1. Instalación y despliegue con Docker

## 1.1. Tecnologías y versiones utilizadas

El proyecto utiliza las siguientes tecnologías:

| Tecnología | Versión o configuración |
|---|---|
| Python | 3.14.7 |
| Dagster | 1.13.35 |
| uv | 0.14.0 (utilizado en el Dockerfile) |
| MinIO Python SDK | >= 7.2.20 |
| MinIO AIStor | Imagen `quay.io/minio/aistor/minio:latest` |
| Docker Desktop | Versión estable compatible con el sistema operativo |
| Docker Compose | Compose V2, incluido en Docker Desktop |
| SQLite | Base de datos local utilizada por el ETL |

La versión de Python se fija mediante `.python-version`. Las dependencias del proyecto se controlan mediante `pyproject.toml` y `uv.lock`.

**Importante:** la imagen de MinIO utiliza la etiqueta `latest`, por lo que puede incorporar actualizaciones posteriores. Las versiones de Docker Desktop y Docker Compose no están fijadas en el repositorio; se recomienda utilizar una versión estable compatible.

## 1.2. Requisitos previos

Antes de comenzar se necesita:

- Un computador con Windows 10/11 compatible o macOS.
- Conexión a Internet.
- Git instalado.
- Docker Desktop instalado y funcionando.
- Una licencia propia de MinIO AIStor Free.
- Las credenciales necesarias para configurar el archivo `.env`.

Los contenedores utilizan imágenes Linux, por lo que Docker debe estar configurado para ejecutar contenedores Linux.

## 1.3. Instalación de Docker Desktop

### Windows

1. Descargar Docker Desktop desde:

   https://www.docker.com/products/docker-desktop/

2. Ejecutar el instalador y seguir las instrucciones.

3. Utilizar el backend WSL 2 cuando esté disponible. Si el instalador solicita habilitar WSL 2, aceptar la configuración.

4. Si WSL todavía no está instalado, abrir PowerShell como administrador y ejecutar:

   ```powershell
   wsl --install
   ```

5. Reiniciar Windows si se solicita.

6. Actualizar WSL:

   ```powershell
   wsl --update
   ```

7. Abrir Docker Desktop desde el menú Inicio y esperar a que termine de iniciarse.

8. Comprobar la instalación desde PowerShell:

   ```powershell
   docker --version
   docker compose version
   docker run hello-world
   ```

Si el último comando muestra el mensaje de bienvenida de Docker, la instalación está funcionando correctamente.

Documentación oficial:

https://docs.docker.com/desktop/setup/install/windows-install/

### macOS

1. Descargar Docker Desktop desde:

   https://www.docker.com/products/docker-desktop/

2. Elegir la versión correspondiente al procesador del equipo:
   - Apple Silicon (M1, M2, M3, M4 y posteriores compatibles).
   - Intel.

3. Abrir el archivo `.dmg` descargado y arrastrar Docker a la carpeta Applications.

4. Abrir Docker Desktop desde Applications y aceptar las condiciones de uso.

5. Esperar a que Docker termine de iniciarse.

6. Abrir Terminal y comprobar la instalación:

   ```bash
   docker --version
   docker compose version
   docker run hello-world
   ```

Si aparece el mensaje de bienvenida de Docker, la instalación está funcionando correctamente.

Documentación oficial:

https://docs.docker.com/desktop/setup/install/mac-install/

**Nota sobre macOS:** la imagen de MinIO utilizada en este proyecto debe ser compatible con la arquitectura del equipo. Si aparece un error relacionado con la arquitectura de la imagen, será necesario revisar su compatibilidad antes de modificar la configuración de Docker.

## 1.4. Descargar el repositorio

Clonar el repositorio de GitHub:

```bash
git clone https://github.com/mvunab/presupuestochile_etl.git
```

Entrar en la carpeta:

```bash
cd presupuestochile_etl
```

Cambiar a la rama que contiene la Dockerización:

```bash
git switch feature/dockerizacion-minio
```

Comprobar la rama actual:

```bash
git branch --show-current
```

El resultado esperado es:

```text
feature/dockerizacion-minio
```

## 1.5. Obtener la licencia de MinIO AIStor Free

Este proyecto utiliza MinIO AIStor Free como almacenamiento de objetos.

MinIO requiere una licencia activa para ejecutar AIStor. Cada persona que reproduzca el proyecto debe obtener su propia licencia.

Procedimiento:

1. Entrar en la página oficial de precios de MinIO:

   https://www.min.io/pricing

2. Buscar el plan **Free**.

3. Seleccionar **Get Started** para iniciar el proceso de obtención de la licencia gratuita.

4. Completar los datos solicitados y aceptar el acuerdo de licencia correspondiente.

5. Descargar el archivo de licencia proporcionado por MinIO.

6. Guardar el archivo en la carpeta raíz del repositorio, con el nombre exacto:

   ```text
   minio.license
   ```

La estructura del proyecto debe quedar así:

```text
presupuestochile_etl/
│
├── Dockerfile
├── compose.yaml
├── minio.license
├── pyproject.toml
├── uv.lock
├── README.md
└── ...
```

La licencia debe permanecer en la carpeta raíz, ya que `compose.yaml` la monta dentro del contenedor de MinIO en `/minio.license`.

**Consideraciones sobre AIStor Free:**

- Está destinado a despliegues de un solo nodo.
- Tiene condiciones específicas de uso para desarrollo y pruebas.
- No incluye todas las funcionalidades empresariales ni soporte con SLA.
- Se deben revisar y aceptar sus condiciones oficiales antes de utilizarlo.

Documentación oficial:

https://docs.min.io/aistor/operations/licenses/

Acuerdo de licencia:

https://www.min.io/legal/aistor-free-agreement

## 1.6. Configurar las variables de entorno (.env)

El proyecto utiliza un archivo `.env` para almacenar las credenciales de MinIO.

Este archivo no está incluido en GitHub porque contiene información sensible. Cada persona debe crearlo localmente.

Desde la carpeta raíz del repositorio:

**Windows (PowerShell):**

```powershell
notepad .env
```

**macOS (Terminal):**

```bash
touch .env
open -e .env
```

Copiar dentro del archivo el siguiente contenido, reemplazando los valores de ejemplo por credenciales propias:

```dotenv
MINIO_ROOT_USER=admin_dipres
MINIO_ROOT_PASSWORD=CAMBIAR_POR_UNA_CLAVE_SEGURA
DIPRES_MINIO_DAGSTER_SECRET=CAMBIAR_POR_OTRA_CLAVE_SEGURA
```

Descripción de las variables:

| Variable | Función |
|---|---|
| `MINIO_ROOT_USER` | Usuario administrador de MinIO. |
| `MINIO_ROOT_PASSWORD` | Contraseña del usuario administrador de MinIO. |
| `DIPRES_MINIO_DAGSTER_SECRET` | Contraseña de la cuenta limitada que utilizará Dagster para acceder a MinIO. |

Se recomienda utilizar contraseñas seguras, diferentes entre sí.

La cuenta de Dagster se crea automáticamente mediante el servicio `minio-init`. Su nombre de usuario es `dipres-dagster`; su contraseña corresponde al valor de `DIPRES_MINIO_DAGSTER_SECRET`.

**Importante:**

- No utilizar las credenciales de otra persona.
- No subir `.env` a GitHub.
- No compartir las contraseñas ni la licencia.
- No cambiar el nombre de las variables, ya que `compose.yaml` depende de ellas.

El archivo `.gitignore` excluye `.env` y `minio.license` del control de versiones.

## 1.7. Validar la configuración

Antes de construir los contenedores, comprobar que Docker Compose reconoce correctamente la configuración.

Desde la carpeta raíz:

```bash
docker compose config --quiet
```

Si el comando termina sin mostrar errores, la configuración es válida.

Si aparece un error indicando que falta una variable de entorno, revisar el archivo `.env` y comprobar que contiene las tres variables requeridas.

También comprobar que existen los archivos:

- `Dockerfile`
- `compose.yaml`
- `.env`
- `minio.license`

## 1.8. Construir las imágenes Docker

Ejecutar:

```bash
docker compose build dagster minio-init
```

Este comando construye las imágenes necesarias para los servicios Dagster y `minio-init`.

Durante el proceso:

1. Se descarga la imagen base de Python 3.14.7.
2. Se instala `uv`.
3. Se instalan las dependencias utilizando `uv.lock`.
4. Se copia el código fuente del proyecto.
5. Se prepara el entorno para ejecutar Dagster.

MinIO utiliza su propia imagen oficial de AIStor, definida en `compose.yaml`.

## 1.9. Levantar los servicios y configurar MinIO

El despliegue se realiza en tres etapas.

### Etapa 1: iniciar MinIO

```bash
docker compose up -d minio
```

Este comando inicia el contenedor de MinIO en segundo plano.

Esperar hasta que el servicio esté disponible.

Comprobar su estado:

```bash
docker compose ps
```

La interfaz web de MinIO estará disponible en:

http://localhost:9001

Para acceder, utilizar las credenciales:

- Usuario: el valor de `MINIO_ROOT_USER`.
- Contraseña: el valor de `MINIO_ROOT_PASSWORD`.

### Etapa 2: inicializar los permisos de Dagster

Ejecutar:

```bash
docker compose --profile setup run --rm minio-init
```

Este paso es necesario para configurar el acceso de Dagster a MinIO.

El servicio ejecuta `cargar_minio.py` con el argumento `--configurar-dagster`.

Entre sus tareas se encuentran:

1. Crear el bucket `dipres-2027`, si todavía no existe.
2. Crear la política de acceso restringido.
3. Crear el usuario `dipres-dagster`.
4. Asignar los permisos correspondientes a ese usuario.

Dagster no utiliza las credenciales administrativas de MinIO. Utiliza una cuenta limitada al bucket y prefijo definidos por el proyecto.

Si la inicialización termina correctamente, se mostrará un mensaje indicando que la cuenta de Dagster fue configurada.

Este paso debe ejecutarse después de iniciar MinIO y antes de iniciar Dagster. Si se reconstruye el entorno conservando los datos y la configuración, no es necesario repetirlo normalmente.

### Etapa 3: iniciar Dagster

```bash
docker compose up -d dagster
```

Este comando inicia el contenedor de Dagster.

El servicio espera a que MinIO esté saludable antes de iniciarse.

La interfaz de Dagster estará disponible en:

http://localhost:3000

Comprobar el estado de ambos servicios:

```bash
docker compose ps
```

Los contenedores principales son:

- `dipres-minio`
- `dipres-dagster`

## 1.10. Ejecutar el flujo ETL desde Dagster

Levantar los contenedores no significa que se hayan descargado automáticamente los documentos de DIPRES. El despliegue prepara y ejecuta los servicios; la extracción se inicia desde Dagster.

Para realizar la carga inicial:

1. Abrir http://localhost:3000.
2. Entrar en la interfaz de Dagster.
3. Localizar el job `catalogar_partidas_2027`.
4. Ejecutarlo para obtener el catálogo de partidas y documentos del Presupuesto 2027.
5. Dejar que el sensor `sensor_partidas_2027` procese las partidas detectadas.
6. Revisar los resultados de las ejecuciones y el estado de las partidas.
7. Ejecutar el job `cargar_dipres_minio` para publicar en MinIO los documentos que todavía no se hayan cargado.

En el flujo diario, el schedule `extraccion_diaria_2027` está configurado para ejecutarse a las 06:00 de `America/Santiago`. El sensor permite detectar y procesar las partidas del catálogo.

En la carga inicial probada en este proyecto se verificaron 72 documentos correspondientes a 33 partidas. Los resultados de una nueva ejecución pueden variar según los documentos publicados por DIPRES en ese momento.

## 1.11. Verificar el despliegue

Se puede comprobar el estado de los contenedores con:

```bash
docker compose ps
```

Para revisar los registros de Dagster:

```bash
docker compose logs -f dagster
```

Para revisar los registros de MinIO:

```bash
docker compose logs -f minio
```

Para comprobar la persistencia, se pueden reiniciar los servicios:

```bash
docker compose restart minio
docker compose restart dagster
```

Los documentos y el estado almacenado deben conservarse porque se utilizan volúmenes persistentes de Docker.

## 1.12. Detener el proyecto

Para detener los servicios:

```bash
docker compose down
```

Este comando detiene y elimina los contenedores, pero conserva los volúmenes.

Para volver a iniciar los servicios después de detenerlos:

```bash
docker compose up -d minio
docker compose up -d dagster
```

La inicialización de MinIO no debería necesitar repetirse si se conservan sus datos y la configuración de usuarios.

**Advertencia:** no utilizar `docker compose down -v` salvo que se desee eliminar también los volúmenes y, con ellos, los datos persistentes del proyecto.

---

# PARTE 2. Dockerización y archivos incorporados en esta rama

## 2.1. Objetivo de la Dockerización

El trabajo realizado en esta rama consiste en preparar el entorno de ejecución del ETL mediante Docker.

Antes de esta modificación, el proyecto dependía de la configuración local de Python, Dagster y MinIO.

Con Docker Compose se separaron los servicios principales:

- **Dagster:** orquestación del ETL, ejecución de las extracciones y transferencia de documentos.
- **MinIO AIStor:** almacenamiento de objetos originales.
- **minio-init:** inicialización del bucket y configuración del usuario y permisos que utilizará Dagster.

La separación permite reproducir el entorno en otros computadores sin tener que configurar manualmente todas las dependencias de Python y los servicios de almacenamiento.

## 2.2. Archivos nuevos y modificados

| Archivo | Función |
|---|---|
| [`Dockerfile`](Dockerfile) | Define la imagen del servicio Dagster. Utiliza Python 3.14.7, instala `uv`, instala las dependencias bloqueadas y prepara el entorno de ejecución. |
| [`compose.yaml`](compose.yaml) | Define los servicios Dagster, MinIO y `minio-init`, sus variables de entorno, puertos, dependencias, volúmenes y comprobaciones de salud. |
| [`.dockerignore`](.dockerignore) | Evita copiar al contexto de construcción archivos innecesarios, datos locales y elementos sensibles. |
| [`.gitignore`](.gitignore) | Excluye archivos locales y sensibles del control de versiones, entre ellos `.env` y `minio.license`. |

### Dockerfile

El `Dockerfile` construye el entorno de Dagster.

Sus principales responsabilidades son:

1. Utilizar Python 3.14.7 como imagen base.
2. Instalar `uv` desde su imagen oficial.
3. Instalar las dependencias declaradas en `uv.lock`.
4. Copiar el código fuente del proyecto.
5. Preparar los directorios de datos y estado de Dagster.
6. Iniciar la interfaz web de Dagster escuchando en el puerto 3000.

### compose.yaml

Es el archivo central de la Dockerización.

Define tres servicios:

**minio**

- Utiliza la imagen oficial de MinIO AIStor.
- Expone el puerto 9000 para las operaciones de almacenamiento.
- Expone el puerto 9001 para la consola web.
- Monta la licencia de MinIO en modo de solo lectura.
- Guarda los objetos en el volumen persistente `minio_data`.
- Incluye una comprobación de salud para verificar que el servicio está disponible.

**dagster**

- Construye su imagen utilizando el `Dockerfile`.
- Expone la interfaz web en el puerto 3000.
- Se conecta a MinIO mediante el nombre del servicio `minio` y el puerto 9000.
- Utiliza las credenciales de la cuenta limitada `dipres-dagster`.
- Comparte el volumen de datos `dipres_data`.
- Mantiene el estado interno de Dagster en `dagster_home`.

**minio-init**

- Se ejecuta bajo el perfil `setup`.
- Utiliza el script `cargar_minio.py`.
- Crea el bucket y configura el usuario y los permisos de Dagster.
- Se ejecuta manualmente mediante Docker Compose.

### Volúmenes persistentes

El proyecto define tres volúmenes:

| Volumen | Contenido |
|---|---|
| `dipres_data` | Documentos descargados y base de datos SQLite. |
| `dagster_home` | Estado e historial interno de Dagster. |
| `minio_data` | Objetos almacenados en MinIO. |

Estos volúmenes permiten conservar los datos aunque se detengan o eliminen los contenedores.

## 2.3. Configuración de la conexión entre Dagster y MinIO

La conexión se realiza mediante variables de entorno.

| Variable | Valor o función |
|---|---|
| `DAGSTER_HOME` | `/opt/dagster/dagster_home` |
| `DIPRES_DATOS_DIR` | `/app/data` |
| `DIPRES_MINIO_ENDPOINT` | `minio:9000` |
| `DIPRES_MINIO_ACCESS_KEY` | `dipres-dagster` |
| `DIPRES_MINIO_SECRET_KEY` | Contraseña configurada en `.env`. |
| `DIPRES_MINIO_SECURE` | `false`, porque la conexión entre los contenedores utiliza HTTP. |

El endpoint `minio:9000` utiliza el nombre del servicio de Compose, de manera que Dagster puede encontrar MinIO dentro de la red interna de Docker.

La cuenta `dipres-dagster` dispone de permisos limitados sobre el bucket `dipres-2027` y el prefijo `dipres2027-raw/`.

## 2.4. Pruebas realizadas

Durante la Dockerización se verificaron los siguientes aspectos:

- Validación de la configuración mediante `docker compose config --quiet`.
- Construcción de las imágenes de Dagster y `minio-init`.
- Inicio de MinIO y comprobación de su estado.
- Inicialización del bucket y de la cuenta limitada de Dagster.
- Inicio de Dagster y acceso a su interfaz web.
- Ejecución de las extracciones de las partidas.
- Carga de documentos originales a MinIO.
- Verificación de tamaño e integridad de los objetos transferidos.
- Reinicio de los servicios y comprobación de la persistencia de los datos.

En la ejecución de prueba se cargaron correctamente **72 documentos**, con un total de **5.199.040 bytes**, sin errores de transferencia.

---

# PARTE 3. ETL de partidas DIPRES 2027 en Dagster y MinIO

## Partidas de DIPRES 2027 en Dagster y MinIO

Implementé el flujo que descarga los PDF y Excel del Presupuesto 2027, guarda los originales y los publica en MinIO. En la carga inicial verifiqué **72 archivos de 33 partidas**. Cada partida puede traer varios documentos, por ejemplo un par PDF y Excel en pesos y otro en dólares.

## Qué pasa con una partida

1. **Dagster descubre y descarga.** A las 06:00 de Santiago, el flujo revisa el catálogo de DIPRES y guarda los enlaces directos. Dagster ejecuta la extracción de cada partida por separado, con hasta tres partidas en paralelo. Los originales se guardan en `data/raw/2027/`.

2. **SQLite registra lo ocurrido.** La base local `data/metadata/dipres_2027_extract.sqlite` sirve de historial auxiliar. Guarda el catálogo, la ruta de cada versión y su huella SHA-256, que permite detectar si cambió el contenido. Registra qué archivos son nuevos, cuáles cambiaron, quedaron iguales o fallaron. Los PDF y Excel se guardan como archivos.

3. **Dagster publica los originales en MinIO.** Al terminar las extracciones, Dagster ejecuta el control de integridad y luego el job `cargar_dipres_minio`. Este job sube las versiones nuevas o que cambiaron y recupera las cargas pendientes. Comprueba tamaño y SHA-256 en MinIO y registra el resultado en la tabla `minio_cargas` de SQLite. Así evita duplicados. Si falla el enlace de una partida, las versiones válidas de las demás pueden seguir su curso.

## Cómo se organizan los archivos en MinIO

Cada original queda en `dipres-2027/dipres2027-raw/<PVID>/<archivo>`. `dipres-2027` identifica el año y `dipres2027-raw` agrupa los originales. El PVID es el identificador que DIPRES usa para cada partida. Por ejemplo, `14250` corresponde a Presidencia de la República. La fecha y los primeros ocho caracteres del SHA-256 preceden al nombre original del archivo para que podamos conservar distintas versiones de un mismo documento.

## Qué hace cada archivo

| Archivo | Función |
|---|---|
| [`src/dagster_test/defs/pipeline_extraccion_partidas.py`](src/dagster_test/defs/pipeline_extraccion_partidas.py) | Define el flujo de Dagster y lanza la publicación en MinIO al cerrar el lote diario. |
| [`src/dagster_test/definitions.py`](src/dagster_test/definitions.py) | Es el punto de entrada que carga las definiciones de Dagster. |
| [`src/dagster_test/fuente_dipres.py`](src/dagster_test/fuente_dipres.py) | Descubre los enlaces oficiales y descarga sus archivos por HTTPS. |
| [`src/dagster_test/extraccion.py`](src/dagster_test/extraccion.py) | Valida y guarda los originales. Registra el catálogo, las versiones y los resultados en SQLite. |
| [`src/dagster_test/transferencia_minio.py`](src/dagster_test/transferencia_minio.py) | Lee el historial SQLite, elige qué versiones publicar y verifica las copias en MinIO. |
| [`cargar_minio.py`](cargar_minio.py) | Permite hacer la carga inicial o revisar el inventario manualmente. También configura el acceso de Dagster al bucket. |
| [`minio-local.ps1`](minio-local.ps1) | Inicia MinIO en Windows y usa las credenciales guardadas en el perfil local. |
| [`pyproject.toml`](pyproject.toml) y [`uv.lock`](uv.lock) | Declaran y fijan las dependencias del proyecto. |
| [`tests/test_carga_minio.py`](tests/test_carga_minio.py) | Comprueba la subida de versiones nuevas y modificadas, la ausencia de duplicados y la recuperación de cargas pendientes. |

## Base para Docker

El flujo está probado con **Python 3.14.7** y **Dagster 1.13.35**. [`.python-version`](.python-version) fija la versión de Python. Usa `uv sync --locked` para instalar la versión de Dagster y las demás dependencias del archivo de bloqueo. El módulo para cargar las definiciones es `dagster_test.definitions`.

El contenedor puede configurar estos valores al arrancar.

| Variable | Uso |
|---|---|
| `DAGSTER_HOME` | Ruta de un volumen persistente para el historial de Dagster. |
| `DIPRES_DATOS_DIR` | Ruta del volumen compartido por la extracción y la carga. Contiene los originales y SQLite. |
| `DIPRES_MINIO_ENDPOINT` | Dirección de MinIO desde el contenedor, por ejemplo `minio:9000` si ese es el nombre del servicio. |
| `DIPRES_MINIO_ACCESS_KEY` y `DIPRES_MINIO_SECRET_KEY` | Credenciales de la cuenta de Dagster, inyectadas al arrancar el contenedor. |
| `DIPRES_MINIO_SECURE` | Usa `true` si ese endpoint habla HTTPS. Su valor predeterminado es `false`. |

La cuenta de Dagster necesita acceso al bucket `dipres-2027`, bajo el prefijo `dipres2027-raw/`. En Windows, `minio-local.ps1` sigue configurando la cuenta local y guardando la credencial en el perfil del usuario.

## Cómo seguirá el flujo por partida

Hoy la unidad de extracción es la **partida**. Los originales quedan identificados por PVID y versión en MinIO. La siguiente etapa es dar a cada partida su propia transformación y su propia carga de datos procesados. Usaremos el PVID para ubicar la entrada y la versión para decidir qué se vuelve a procesar. Así podremos trabajar en paralelo y reintentar solo la partida que falle.

--Celso.