"""Pipeline batch de exposición crediticia con PySpark + Spark SQL (SPEC §1, §2 y §3.3)."""

from __future__ import annotations

import json
import logging
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from src import __version__

logger = logging.getLogger(__name__)

# --- Reglas de gobernanza (SPEC §2): única fuente de los umbrales ---------------------------
UMBRAL_CONCENTRACION_EUROS = 10_000_000.0
UMBRAL_CONCENTRACION_PESO = 0.15
UMBRAL_RATING_CRITICO_EUROS = 2_000_000.0
RATINGS_ESPECULATIVOS = ("BB-", "B+", "B", "CCC")

# --- Esquema estricto de entrada (SPEC §3.1): nunca inferSchema ------------------------------
ESQUEMA_CARTERA = StructType([
    StructField("id_operacion", StringType(), nullable=False),
    StructField("contraparte", StringType(), nullable=False),
    StructField("grupo_empresarial", StringType(), nullable=False),
    StructField("sector", StringType(), nullable=False),
    StructField("pais", StringType(), nullable=False),
    StructField("importe_bruto_euros", DoubleType(), nullable=False),
    StructField("garantia_euros", DoubleType(), nullable=False),
    StructField("rating_crediticio", StringType(), nullable=False),
    StructField("pd_estimada", DoubleType(), nullable=False),
    StructField("lgd_estimada", DoubleType(), nullable=False),
])

NOMBRE_GRUPOS_PARQUET = "exposicion_grupos.parquet"
NOMBRE_SECTORES_PARQUET = "exposicion_sectores.parquet"
NOMBRE_OPERACIONES_PARQUET = "operaciones_procesadas.parquet"
NOMBRE_RESUMEN_JSON = "resumen_dashboard.json"


def crear_spark_session(nombre_app: str = "pyspark-credit-exposure",
                        master: str = "local[*]") -> SparkSession:
    """SparkSession ajustada a un contenedor: local, pocas particiones de shuffle y sin UI."""
    return (
        SparkSession.builder
        .appName(nombre_app)
        .master(master)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.memory", "1g")
        .getOrCreate()
    )


def leer_cartera(spark: SparkSession, ruta_csv: str | Path) -> DataFrame:
    """Lee el CSV con esquema estricto; una fila inválida hace fallar la lectura (FAILFAST)."""
    return spark.read.csv(
        str(ruta_csv), schema=ESQUEMA_CARTERA, header=True, mode="FAILFAST", sep=",",
    )


def _lista_sql(valores: tuple[str, ...]) -> str:
    return ", ".join(f"'{v}'" for v in valores)


def calcular_metricas_operacion(df_cartera: DataFrame) -> DataFrame:
    """Añade por operación `exposicion_neta` (EAD), `perdida_esperada` (EL) y `es_especulativo`."""
    df_cartera.createOrReplaceTempView("operaciones")
    return df_cartera.sparkSession.sql(f"""
        SELECT *,
               GREATEST(importe_bruto_euros - garantia_euros, CAST(0 AS DOUBLE)) AS exposicion_neta,
               GREATEST(importe_bruto_euros - garantia_euros, CAST(0 AS DOUBLE))
                   * pd_estimada * lgd_estimada                               AS perdida_esperada,
               rating_crediticio IN ({_lista_sql(RATINGS_ESPECULATIVOS)})     AS es_especulativo
        FROM operaciones
    """)


def _peso_sobre_total(columna: str) -> F.Column:
    """Peso de cada fila sobre el total de la cartera con una ventana sin partición."""
    total = F.sum(columna).over(Window.partitionBy())
    return F.when(total > 0, F.col(columna) / total).otherwise(F.lit(0.0))


def agregar_por_grupo(df_operaciones: DataFrame) -> DataFrame:
    """Concentración por grupo empresarial con pesos, ranking y alertas de gobernanza (SPEC §2)."""
    df_operaciones.createOrReplaceTempView("operaciones_calculadas")
    spark = df_operaciones.sparkSession
    df = spark.sql("""
        SELECT grupo_empresarial,
               COUNT(*)                                   AS num_operaciones,
               COUNT(DISTINCT contraparte)                AS num_contrapartes,
               MODE(sector)                               AS sector_principal,
               SUM(importe_bruto_euros)                   AS importe_bruto_euros,
               SUM(garantia_euros)                        AS garantia_euros,
               SUM(exposicion_neta)                       AS exposicion_neta,
               SUM(perdida_esperada)                      AS perdida_esperada,
               SUM(CASE WHEN es_especulativo THEN exposicion_neta ELSE 0D END)
                                                          AS exposicion_especulativa
        FROM operaciones_calculadas
        GROUP BY grupo_empresarial
    """)
    ventana_ranking = Window.partitionBy().orderBy(F.desc("exposicion_neta"), F.asc("grupo_empresarial"))
    return (
        df.withColumn("peso_cartera", _peso_sobre_total("exposicion_neta"))
        .withColumn("ranking", F.row_number().over(ventana_ranking))
        .withColumn(
            "alerta_concentracion",
            (F.col("exposicion_neta") > F.lit(UMBRAL_CONCENTRACION_EUROS))
            | (F.col("peso_cartera") > F.lit(UMBRAL_CONCENTRACION_PESO)),
        )
        .withColumn(
            "alerta_rating_critico",
            F.col("exposicion_especulativa") > F.lit(UMBRAL_RATING_CRITICO_EUROS),
        )
        .orderBy("ranking")
    )


def agregar_por_sector(df_operaciones: DataFrame) -> DataFrame:
    """Concentración por sector económico."""
    df_operaciones.createOrReplaceTempView("operaciones_calculadas")
    df = df_operaciones.sparkSession.sql("""
        SELECT sector,
               COUNT(*)                          AS num_operaciones,
               COUNT(DISTINCT grupo_empresarial) AS num_grupos,
               SUM(importe_bruto_euros)          AS importe_bruto_euros,
               SUM(exposicion_neta)              AS exposicion_neta,
               SUM(perdida_esperada)             AS perdida_esperada
        FROM operaciones_calculadas
        GROUP BY sector
    """)
    return (
        df.withColumn("peso_cartera", _peso_sobre_total("exposicion_neta"))
        .orderBy(F.desc("exposicion_neta"), F.asc("sector"))
    )


def _alertas(fila: dict) -> list[str]:
    alertas = []
    if fila["alerta_concentracion"]:
        alertas.append("CONCENTRACION_ALTA")
    if fila["alerta_rating_critico"]:
        alertas.append("RATING_CRITICO")
    return alertas


def construir_resumen(df_operaciones: DataFrame, df_grupos: DataFrame,
                      df_sectores: DataFrame) -> dict:
    """Resumen JSON para el dashboard: KPIs, umbrales, ranking de grupos y desglose sectorial."""
    totales = df_operaciones.agg(
        F.count("*").alias("num_operaciones"),
        F.sum("importe_bruto_euros").alias("exposicion_bruta_total"),
        F.sum("garantia_euros").alias("garantias_total"),
        F.sum("exposicion_neta").alias("exposicion_neta_total"),
        F.sum("perdida_esperada").alias("perdida_esperada_total"),
    ).first().asDict()

    grupos = []
    for fila in df_grupos.collect():
        d = fila.asDict()
        d["alertas"] = _alertas(d)
        grupos.append(d)
    sectores = [fila.asDict() for fila in df_sectores.collect()]

    ead = totales["exposicion_neta_total"] or 0.0
    kpis = {
        "num_operaciones": totales["num_operaciones"],
        "num_grupos": len(grupos),
        "exposicion_bruta_total": totales["exposicion_bruta_total"] or 0.0,
        "garantias_total": totales["garantias_total"] or 0.0,
        "exposicion_neta_total": ead,
        "perdida_esperada_total": totales["perdida_esperada_total"] or 0.0,
        "ratio_el_ead": (totales["perdida_esperada_total"] / ead) if ead else 0.0,
        "grupos_en_alerta": sum(1 for g in grupos if g["alertas"]),
        "grupos_alerta_concentracion": sum(1 for g in grupos if g["alerta_concentracion"]),
        "grupos_alerta_rating_critico": sum(1 for g in grupos if g["alerta_rating_critico"]),
    }
    return {
        "generado_en": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "version": __version__,
        "motor": f"Apache Spark {df_operaciones.sparkSession.version}",
        "umbrales": {
            "concentracion_euros": UMBRAL_CONCENTRACION_EUROS,
            "concentracion_peso": UMBRAL_CONCENTRACION_PESO,
            "rating_critico_euros": UMBRAL_RATING_CRITICO_EUROS,
            "ratings_especulativos": list(RATINGS_ESPECULATIVOS),
        },
        "kpis": kpis,
        "grupos": grupos,
        "sectores": sectores,
    }


def _escribir_json_atomico(datos: dict, ruta: Path) -> None:
    """Escribe en un temporal y lo renombra: un lector nunca ve un JSON a medias."""
    ruta.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporal = tempfile.mkstemp(dir=ruta.parent, suffix=".tmp")
    with os.fdopen(descriptor, "w", encoding="utf-8") as fichero:
        json.dump(datos, fichero, ensure_ascii=False, indent=2)
    os.replace(temporal, ruta)


def ejecutar_pipeline(spark: SparkSession, ruta_csv: str | Path, dir_salida: str | Path) -> dict:
    """Orquesta lectura → métricas → agregaciones → Parquet + JSON. Devuelve el resumen."""
    dir_salida = Path(dir_salida)
    df_operaciones = calcular_metricas_operacion(leer_cartera(spark, ruta_csv)).cache()
    try:
        df_grupos = agregar_por_grupo(df_operaciones).cache()
        df_sectores = agregar_por_sector(df_operaciones).cache()

        df_grupos.write.mode("overwrite").parquet(str(dir_salida / NOMBRE_GRUPOS_PARQUET))
        df_sectores.write.mode("overwrite").parquet(str(dir_salida / NOMBRE_SECTORES_PARQUET))
        # Detalle por operación para la exploración paginada del dashboard (SPEC §3.4.1).
        (
            df_operaciones.orderBy("id_operacion").coalesce(1)
            .write.mode("overwrite").parquet(str(dir_salida / NOMBRE_OPERACIONES_PARQUET))
        )

        resumen = construir_resumen(df_operaciones, df_grupos, df_sectores)
        _escribir_json_atomico(resumen, dir_salida / NOMBRE_RESUMEN_JSON)
        logger.info(
            "Pipeline completado: %s operaciones, %s grupos, %s en alerta",
            resumen["kpis"]["num_operaciones"], resumen["kpis"]["num_grupos"],
            resumen["kpis"]["grupos_en_alerta"],
        )
        df_grupos.unpersist()
        df_sectores.unpersist()
        return resumen
    finally:
        df_operaciones.unpersist()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    sesion = crear_spark_session()
    try:
        r = ejecutar_pipeline(sesion, Path("data/raw/cartera_cib.csv"), Path("data/processed"))
        print(json.dumps(r["kpis"], ensure_ascii=False, indent=2))
    finally:
        sesion.stop()
