
# Imagen base: Python 3.14.7, la versión definida por el proyecto
FROM python:3.14.7-slim

# Instalamos uv desde su imagen oficial
COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /uvx /bin/

# Configuración de Python y uv
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

# Directorio de trabajo dentro del contenedor
WORKDIR /app

# Copiamos primero los archivos de dependencias
COPY pyproject.toml uv.lock .python-version README.md ./

# Instalamos las dependencias sin instalar todavía nuestro proyecto
RUN uv sync --locked --all-groups --no-install-project

# Copiamos el código fuente
COPY src ./src

COPY cargar_minio.py ./

# Instalamos el proyecto
RUN uv sync --locked --all-groups

# Directorios que utilizaremos para almacenar datos y estado de Dagster
RUN mkdir -p /app/data /opt/dagster/dagster_home

# Variables de entorno para los servicios
ENV DAGSTER_HOME=/opt/dagster/dagster_home \
    DIPRES_DATOS_DIR=/app/data

# Puerto de la interfaz web de Dagster
EXPOSE 3000

# Iniciamos Dagster escuchando desde fuera del contenedor
CMD ["uv", "run", "dg", "dev", "--host", "0.0.0.0", "--port", "3000"]
