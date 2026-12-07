# CLAUDE.md — PySpark Credit Exposure

Instrucciones para Claude Code en este repositorio. Se leen al inicio de cada sesión.

## Qué es
Pipeline batch con Apache Spark (PySpark + Spark SQL) que calcula la exposición crediticia de una
cartera corporativa CIB sintética (500 operaciones), escribe Parquet + un resumen JSON y lo sirve en
un dashboard FastAPI en el puerto **8001**. Fuente de verdad: [`SPEC.md`](SPEC.md). Idioma del
código, comentarios, mensajes de error y documentación: **español**.

## Metodología Spec-First (obligatoria)
Cualquier cambio de comportamiento sigue este orden, sin saltarse pasos:
1. Actualizar `SPEC.md`: sección afectada, **historial de cambios** y versión de la spec.
2. Implementar en `src/` (pipeline, dashboard o `src/static/index.html`).
3. Añadir o ajustar tests y su fila en la tabla de trazabilidad de SPEC §6.
4. Ejecutar los tests **dentro de Docker** y dejarlos en verde.
5. Actualizar `README.md` si cambia el uso.

Para un cambio de la API, sube también `__version__` en `src/__init__.py` y los ejemplos de
`/health` en SPEC y README. Usa el comando `/spec-change` para guiar este flujo.

## Invariantes que no se pueden romper
- **Fórmulas de Basilea (SPEC §1):**
  - `EAD = exposicion_neta = GREATEST(importe_bruto_euros − garantia_euros, 0)`. Nunca negativa:
    una garantía mayor que el importe da `0.0` y no compensa a otras operaciones.
  - `EL = perdida_esperada = EAD × pd_estimada × lgd_estimada`.
  - `peso_cartera = EAD_grupo / SUM(EAD_grupo) OVER (Window.partitionBy())`; `0.0` si la EAD total es 0.
- **Gobernanza (SPEC §2), por grupo empresarial y con umbrales estrictos (`>`):**
  - `CONCENTRACION_ALTA` si `EAD_grupo > 10.000.000 €` **o** `peso_cartera > 15 %`.
  - `RATING_CRITICO` si la EAD del grupo en ratings `BB-`, `B+`, `B` o `CCC` supera `2.000.000 €`.
    `BB+` y `BB` **no** cuentan.
  - Los umbrales viven solo en las constantes de `src/spark_pipeline.py` y se publican en el JSON
    (`umbrales`). No los dupliques en otro sitio.
- **La UI no aplica reglas de negocio:** muestra las alertas, `es_especulativo` y
  `totales_filtrados` que calculan Spark o la API; nunca los recalcula en JavaScript.
- **Esquema estricto:** el CSV se lee con `ESQUEMA_CARTERA` (`StructType`) y `mode=FAILFAST`.
  Prohibido `inferSchema=True`.
- **Reproducibilidad:** el generador usa `seed=42`; el mismo seed debe dar el mismo CSV byte a byte.
- **Datos sintéticos:** nombres de grupos y contrapartes ficticios. No usar marcas, logotipos ni
  datos reales de entidades: es un proyecto personal, no afiliado a ningún banco.

## Comandos oficiales (Docker)
Spark necesita una JVM: **no ejecutes `pytest` en Windows local**.
- Levantar (y reconstruir tras cambiar código): `docker compose up -d --build`
- Tests: `docker compose exec spark-dashboard pytest -v`
- Estado: `docker ps` y `curl http://localhost:8001/health`
- Recalcular en vivo: `curl -X POST http://localhost:8001/api/v1/recalcular`
- Capturas del README (entorno aparte con Playwright, nunca en `requirements.txt`):
  `python scripts/capturar_pantallas.py`

El código se copia en la imagen (no hay volumen montado): tras editar `src/` o `tests/`, reconstruye
antes de ejecutar los tests.

## Convenciones de tests
- Una `SparkSession` de sesión (`local[2]`) compartida; los DataFrames de prueba se crean con
  `spark.createDataFrame(filas, ESQUEMA_CARTERA)` y el helper `_op(...)`.
- Para probar un umbral, diluye el peso con `_cartera_de_relleno(...)` y cubre el valor exacto del
  umbral (no debe alertar).
- Los tests de la API usan un directorio temporal (`CREDIT_EXPOSURE_DATA_DIR`) e inyectan la sesión
  de test en `dashboard._spark` con `_spark_es_propia = False`, para que el dashboard no la detenga.
- Cada test nuevo lleva su identificador (E*, L*, C*, R*, S*, G*, P*, A*…) en SPEC §6.

## No hacer
- No añadir dependencias sin reflejarlas en `requirements.txt` y en SPEC §5.
- No relajar una regla de gobernanza para que pase un test: si un test falla, el problema está en
  el código o en el dato de prueba.
- No subir `data/` ni ficheros `.parquet` al repositorio (están en `.gitignore`).
