"""Dashboard FastAPI de exposición crediticia (SPEC §3.4). Puerto 8001."""

from __future__ import annotations

import json
import logging
import math
import os
import threading
import time
import unicodedata
from contextlib import asynccontextmanager
from pathlib import Path

import pyarrow.parquet as pq
from fastapi import FastAPI, HTTPException, Query
from fastapi.concurrency import run_in_threadpool
from fastapi.openapi.docs import get_redoc_html, get_swagger_ui_html
from fastapi.responses import FileResponse, HTMLResponse
from fastapi.staticfiles import StaticFiles
from pyspark.sql import SparkSession

from src import __version__, data_generator, spark_pipeline

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("pyspark_credit_exposure.dashboard")

DIR_ESTATICOS = Path(__file__).parent / "static"
DIR_IMAGENES = DIR_ESTATICOS / "img"

# Una única SparkSession por proceso. Si la crea este módulo, la detiene al apagar; si la
# inyectan los tests (asignando `_spark`), no la toca.
_spark: SparkSession | None = None
_spark_es_propia = False
_lock_pipeline = threading.Lock()
# Operaciones procesadas en memoria (PyArrow), válidas hasta el siguiente recálculo.
_operaciones_cache: list[dict] | None = None


def _dir_datos() -> Path:
    return Path(os.getenv("CREDIT_EXPOSURE_DATA_DIR", "data"))


def _ruta_csv() -> Path:
    return _dir_datos() / "raw" / "cartera_cib.csv"


def _dir_procesados() -> Path:
    return _dir_datos() / "processed"


def _ruta_resumen() -> Path:
    return _dir_procesados() / spark_pipeline.NOMBRE_RESUMEN_JSON


def _datos_disponibles() -> bool:
    d = _dir_procesados()
    return all((d / nombre).exists() for nombre in (
        spark_pipeline.NOMBRE_RESUMEN_JSON,
        spark_pipeline.NOMBRE_GRUPOS_PARQUET,
        spark_pipeline.NOMBRE_SECTORES_PARQUET,
        spark_pipeline.NOMBRE_OPERACIONES_PARQUET,
    ))


def obtener_spark() -> SparkSession:
    global _spark, _spark_es_propia
    if _spark is None:
        _spark = spark_pipeline.crear_spark_session()
        _spark_es_propia = True
    return _spark


def ejecutar_pipeline_completo() -> dict:
    """Genera el CSV si falta y ejecuta el pipeline Spark. Serializado con un lock."""
    global _operaciones_cache
    with _lock_pipeline:
        if not _ruta_csv().exists():
            logger.info("No existe la cartera de entrada: se genera el dataset sintético")
            data_generator.generar_csv(_ruta_csv())
        resumen = spark_pipeline.ejecutar_pipeline(obtener_spark(), _ruta_csv(), _dir_procesados())
        _operaciones_cache = None  # se recargará del Parquet nuevo en la próxima consulta
        return resumen


def _operaciones() -> list[dict]:
    """Operaciones procesadas, leídas con PyArrow bajo el lock (nunca a mitad de una escritura)."""
    global _operaciones_cache
    with _lock_pipeline:
        if _operaciones_cache is None:
            ruta = _dir_procesados() / spark_pipeline.NOMBRE_OPERACIONES_PARQUET
            if not ruta.exists():
                raise HTTPException(status_code=503, detail="Los datos procesados aún no están disponibles.")
            filas = pq.read_table(ruta).to_pylist()
            _operaciones_cache = sorted(filas, key=lambda f: f["id_operacion"])
        return _operaciones_cache


def _normalizar(texto: str) -> str:
    """Minúsculas y sin tildes, para buscar «orion» y encontrar «Orión»."""
    descompuesto = unicodedata.normalize("NFKD", texto.casefold())
    return "".join(c for c in descompuesto if not unicodedata.combining(c))


@asynccontextmanager
async def lifespan(_: FastAPI):
    global _spark, _spark_es_propia
    if not _datos_disponibles():
        logger.info("Sin datos procesados: se ejecutan data_generator + spark_pipeline")
        await run_in_threadpool(ejecutar_pipeline_completo)
    yield
    if _spark is not None and _spark_es_propia:
        _spark.stop()
        _spark, _spark_es_propia = None, False


app = FastAPI(
    title="PySpark Credit Exposure",
    description="Exposición crediticia CIB (EAD, EL y concentración) calculada con Apache Spark. "
                "Prueba de concepto con datos sintéticos.",
    version=__version__,
    lifespan=lifespan,
    # /docs y /redoc se definen abajo para usar la logomarca como favicon (SPEC §3.4.3).
    docs_url=None,
    redoc_url=None,
)
app.mount("/static", StaticFiles(directory=DIR_ESTATICOS), name="static")


@app.get("/", include_in_schema=False)
def dashboard() -> FileResponse:
    return FileResponse(DIR_ESTATICOS / "index.html", media_type="text/html")


@app.get("/favicon.png", include_in_schema=False)
@app.get("/favicon.ico", include_in_schema=False)
def favicon_png() -> FileResponse:
    """Icono en PNG 64×64. /favicon.ico es la ruta que piden los navegadores por defecto."""
    return FileResponse(DIR_IMAGENES / "favicon.png", media_type="image/png")


@app.get("/favicon.svg", include_in_schema=False)
def favicon_svg() -> FileResponse:
    return FileResponse(DIR_IMAGENES / "icono.svg", media_type="image/svg+xml")


@app.get("/docs", include_in_schema=False)
def documentacion_swagger() -> HTMLResponse:
    return get_swagger_ui_html(
        openapi_url=app.openapi_url, title=f"{app.title} · Documentación", swagger_favicon_url="/favicon.png",
    )


@app.get("/redoc", include_in_schema=False)
def documentacion_redoc() -> HTMLResponse:
    return get_redoc_html(openapi_url=app.openapi_url, title=f"{app.title} · ReDoc", redoc_favicon_url="/favicon.png")


@app.get("/health")
def health() -> dict:
    import pyspark

    return {
        "status": "ok",
        "servicio": "pyspark-credit-exposure",
        "version": __version__,
        "spark_version": pyspark.__version__,
        "datos_disponibles": _datos_disponibles(),
    }


@app.get("/api/v1/riesgo-cartera")
def riesgo_cartera() -> dict:
    ruta = _ruta_resumen()
    if not ruta.exists():
        raise HTTPException(status_code=503, detail="Los datos procesados aún no están disponibles.")
    with ruta.open(encoding="utf-8") as fichero:
        return json.load(fichero)


CAMPOS_OPERACION = (
    "id_operacion", "contraparte", "grupo_empresarial", "sector", "pais", "importe_bruto_euros",
    "garantia_euros", "exposicion_neta", "rating_crediticio", "pd_estimada", "lgd_estimada",
    "perdida_esperada", "es_especulativo",
)
CAMPOS_TOTALES = ("importe_bruto_euros", "garantia_euros", "exposicion_neta", "perdida_esperada")


@app.get("/api/v1/operaciones")
def operaciones(
    page: int = Query(1, ge=1, description="Página (desde 1)"),
    page_size: int = Query(20, ge=1, le=1000, description="Operaciones por página (1–1000)"),
    offset: int | None = Query(None, ge=0, description="Fila inicial (base 0); si se indica, ignora `page`"),
    grupo: str | None = Query(None, description="Grupo empresarial exacto"),
    search: str | None = Query(None, description="Texto en ID, contraparte o grupo"),
) -> dict:
    filas = _operaciones()
    if grupo:
        filas = [f for f in filas if f["grupo_empresarial"] == grupo]
    if search and search.strip():
        aguja = _normalizar(search.strip())
        filas = [
            f for f in filas
            if any(aguja in _normalizar(f[c]) for c in ("id_operacion", "contraparte", "grupo_empresarial"))
        ]
    total = len(filas)
    if offset is not None:  # rango arbitrario (p. ej. 45-70): manda sobre `page`
        inicio, page = offset, offset // page_size + 1
    else:
        inicio = (page - 1) * page_size
    return {
        "items": [{c: f[c] for c in CAMPOS_OPERACION} for f in filas[inicio:inicio + page_size]],
        "total": total,
        "page": page,
        "page_size": page_size,
        "total_pages": math.ceil(total / page_size),
        "offset": inicio,
        # Sumas sobre todo el conjunto filtrado, no solo la página (SPEC §3.4.1).
        "totales_filtrados": {c: round(math.fsum(f[c] for f in filas), 2) for c in CAMPOS_TOTALES},
    }


@app.post("/api/v1/recalcular")
async def recalcular() -> dict:
    inicio = time.perf_counter()
    try:
        resumen = await run_in_threadpool(ejecutar_pipeline_completo)
    except Exception as exc:  # noqa: BLE001 - se informa sin exponer trazas al cliente
        logger.exception("Fallo al ejecutar el pipeline Spark")
        raise HTTPException(status_code=500, detail="Error al ejecutar el pipeline Spark.") from exc
    return {
        "estado": "ok",
        "duracion_segundos": round(time.perf_counter() - inicio, 2),
        "resumen": resumen,
    }
