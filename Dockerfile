FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    JAVA_HOME=/usr/lib/jvm/default-java \
    PYSPARK_PYTHON=python3 \
    CREDIT_EXPOSURE_DATA_DIR=/app/data

# JVM necesaria para Spark (default-jre-headless crea el enlace /usr/lib/jvm/default-java).
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Dependencias primero: esta capa se reutiliza mientras requirements.txt no cambie.
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY pytest.ini .
COPY src/ ./src/
COPY tests/ ./tests/

# El servicio no necesita privilegios de root; /app debe ser escribible para data/ y Spark.
RUN useradd --create-home --uid 1000 appuser && mkdir -p /app/data && chown -R appuser:appuser /app
USER appuser

EXPOSE 8001

# El primer arranque genera los datos y ejecuta Spark: margen amplio de arranque.
HEALTHCHECK --interval=30s --timeout=5s --start-period=120s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8001/health', timeout=4)"

CMD ["uvicorn", "src.dashboard:app", "--host", "0.0.0.0", "--port", "8001"]
