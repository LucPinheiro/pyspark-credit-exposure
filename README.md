# PySpark Credit Exposure

Prueba de concepto de **procesamiento batch distribuido con Apache Spark** (PySpark + Spark SQL)
sobre una cartera sintética de 500 operaciones crediticias corporativas (CIB). Calcula la
exposición neta (EAD), la pérdida esperada (EL) y la concentración de riesgo por grupo
empresarial y sector, aplica dos reglas de gobernanza y lo muestra en un dashboard web en el
puerto **8001**.

> Proyecto personal con datos **sintéticos** y nombres **ficticios**. No está afiliado a ninguna
> entidad financiera ni usa información interna. La especificación completa está en
> [`SPEC.md`](SPEC.md) (fuente de verdad, metodología Spec-First).

## Fórmulas (Basilea)

| Métrica | Fórmula | Nota |
|---|---|---|
| **EAD** — Exposición neta (*Exposure at Default*) | `GREATEST(importe_bruto_euros − garantia_euros, 0)` | Nunca negativa: si la garantía cubre o supera el importe, la EAD es `0` |
| **EL** — Pérdida esperada (*Expected Loss*) | `EAD × PD × LGD` | PD = probabilidad de impago a 12 meses; LGD = severidad, ambas en `[0, 1]` |
| **Peso en cartera** | `EAD_grupo / SUM(EAD_grupo) OVER ()` | *Window function* sin partición (`Window.partitionBy()`) |

Simplificación de la PoC: no se aplican CCF, *haircuts* ni *netting* (ver SPEC §1.1).

## Reglas de gobernanza

| Alerta | Se activa si (por grupo empresarial) |
|---|---|
| 🔴 `CONCENTRACION_ALTA` | EAD del grupo **> 10.000.000 €** **o** **> 15 %** de la EAD total de la cartera |
| 🟠 `RATING_CRITICO` | EAD en operaciones con rating `BB-`, `B+`, `B` o `CCC` **> 2.000.000 €** |

Los umbrales son estrictos: un valor exactamente igual no alerta.

## Arquitectura

```
src/data_generator.py ─► data/raw/cartera_cib.csv            (500 operaciones, seed=42)
                                  │  StructType estricto, sin inferSchema, FAILFAST
                                  ▼
src/spark_pipeline.py   SparkSession local[*] · shuffle.partitions=4
   Spark SQL (vistas temporales) ─ EAD, EL, flag especulativo
   GROUP BY grupo / sector       ─ concentración
   Window.partitionBy()          ─ peso sobre la cartera + ranking
   ├─► data/processed/exposicion_grupos.parquet
   ├─► data/processed/exposicion_sectores.parquet
   ├─► data/processed/operaciones_procesadas.parquet
   └─► data/processed/resumen_dashboard.json
                                  ▼
src/dashboard.py        FastAPI :8001  ─►  src/static/index.html (Tailwind vía CDN)
```

```
pyspark-credit-exposure/
├── SPEC.md                  Especificación (fuente de verdad)
├── Dockerfile               python:3.11-slim + default-jre-headless (JVM para Spark)
├── docker-compose.yml       servicio spark-dashboard en 8001
├── requirements.txt
├── pytest.ini
├── src/
│   ├── data_generator.py    cartera sintética reproducible
│   ├── spark_pipeline.py    motor ETL PySpark + Spark SQL
│   ├── dashboard.py         API + dashboard FastAPI
│   └── static/index.html    interfaz web
└── tests/test_pipeline.py   tests unitarios, de pipeline y de API
```

## Levantar el servicio

Requisitos: Docker Desktop. No hace falta Java ni Python en el host.

```powershell
cd pyspark-credit-exposure
docker compose up -d --build
```

Abre <http://localhost:8001>. En el primer arranque el contenedor genera la cartera y ejecuta
el pipeline Spark antes de aceptar peticiones (unos segundos). El botón **«Ejecutar Pipeline
PySpark»** vuelve a lanzar el cálculo en vivo.

| Método | Ruta | Descripción |
|---|---|---|
| `GET` | `/` | Dashboard |
| `GET` | `/health` | Estado del servicio |
| `GET` | `/api/v1/riesgo-cartera` | Resumen JSON calculado por Spark (KPIs, grupos, sectores, umbrales) |
| `GET` | `/api/v1/operaciones` | Las 500 operaciones con EAD y EL, paginadas (`page` u `offset`, `page_size` 1–1000) y filtrables (`grupo` exacto, `search` en empresa/grupo/ID) |
| `POST` | `/api/v1/recalcular` | Re-ejecuta el pipeline y devuelve el nuevo resumen |
| `GET` | `/docs` | Documentación OpenAPI |

Ejemplo de `/health`:

```json
{"status": "ok", "servicio": "pyspark-credit-exposure", "version": "0.4.0", "spark_version": "3.5.3", "datos_disponibles": true}
```

Ejemplo de `/api/v1/operaciones?page=1&page_size=20&grupo=Grupo%20Orión`:

```json
{"items": [{"id_operacion": "OP-2026-00001", "contraparte": "Orión Industrial S.A.", "exposicion_neta": 6146304.98, "perdida_esperada": 9171.3, "...": "..."}],
 "total": 5, "page": 1, "page_size": 20, "total_pages": 1,
 "totales_filtrados": {"importe_bruto_euros": …, "garantia_euros": …, "exposicion_neta": …, "perdida_esperada": …}}
```

En el dashboard, la tabla tiene dos pestañas: **Grupos Empresariales** (60 grupos, 15 por
página) y **Operaciones Individuales** (500 operaciones, 20 por página, con buscador y una fila
«TOTAL FILTRADO» con las sumas de todo lo filtrado). Al pulsar un grupo se abre la pestaña de
operaciones filtrada por ese grupo.

El paginador compacto, arriba a la derecha, muestra `1-20 / 500`. Haz clic en `1-20` para escribir
un rango (`41-60`, `1-500`) o una fila inicial (`120`) y pulsa `Enter`; `<` y `>` avanzan un tramo.

Para parar: `docker compose down`.

## Tests (dentro de Docker)

Spark necesita una JVM, así que los tests se ejecutan **dentro del contenedor**, no en Windows:

```powershell
docker compose exec spark-dashboard pytest -v
```

Cubren la EAD (incluido el caso garantía > importe → `0.0`), la EL, ambas reglas de gobernanza
con sus umbrales exactos, el esquema estricto, el generador, el pipeline extremo a extremo
(Parquet leído con PyArrow) y los endpoints. La trazabilidad test ↔ requisito está en SPEC §6.

## Ejecución sin dashboard (dentro del contenedor)

```powershell
docker compose exec spark-dashboard python -m src.data_generator
docker compose exec spark-dashboard python -m src.spark_pipeline
```
