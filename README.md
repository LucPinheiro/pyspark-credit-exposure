<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="src/static/img/logo-oscuro.svg">
    <img src="src/static/img/logo.svg" alt="PySpark Credit Exposure" width="380">
  </picture>
</p>

<p align="center">
  <strong>Exposición crediticia de una cartera corporativa calculada en batch con Apache Spark: EAD, pérdida esperada y concentración de riesgo con alertas de gobernanza.</strong>
</p>

<p align="center">
  <img alt="Python 3.11+" src="https://img.shields.io/badge/python-3.11%2B-1D5FA8">
  <img alt="PySpark 3.5" src="https://img.shields.io/badge/PySpark-3.5-0B1F3A">
  <img alt="Spark SQL" src="https://img.shields.io/badge/Spark%20SQL-Window%20Functions-0B1F3A">
  <img alt="FastAPI" src="https://img.shields.io/badge/API-FastAPI-0B1F3A">
  <img alt="Docker Compose" src="https://img.shields.io/badge/deploy-Docker%20Compose-1D5FA8">
  <img alt="Spec-First" src="https://img.shields.io/badge/método-Spec--First-F2A93B">
  <img alt="Claude Code" src="https://img.shields.io/badge/desarrollado%20con-Claude%20Code-F2A93B">
</p>

> **Aviso:** proyecto personal con fines formativos y de portfolio (PoC). No está afiliado a
> ninguna entidad financiera ni usa información interna de ninguna. La cartera es **sintética** y los
> nombres de grupos y sociedades son **ficticios**.

## Qué es

Una prueba de concepto de **procesamiento batch distribuido** para el área de Riesgos de
**Corporate & Investment Banking (CIB)**. Toma una cartera de 500 operaciones de préstamo
corporativo y, con **Apache Spark** (PySpark + Spark SQL), calcula:

- **Exposición neta (EAD):** lo que se perdería si la contraparte quiebra, tras descontar garantías.
- **Pérdida esperada (EL):** la fórmula estándar de Basilea `EAD × PD × LGD`.
- **Concentración de riesgo** por grupo empresarial y por sector, con su peso sobre la cartera.
- **Alertas de gobernanza** `CONCENTRACION_ALTA` y `RATING_CRITICO`.

Los resultados se guardan en **Parquet** (formato columnar) y en un **resumen JSON**, y se exploran
en un **dashboard web** servido por FastAPI en el puerto **8001**: KPIs, ranking de grupos con
alertas, las 500 operaciones con filtros y paginación, y el desglose sectorial.

**No decide nada:** señala dónde está el riesgo para que un analista lo revise.

## Capturas

<p align="center">
  <img src="docs/img/dashboard-general.png" alt="Vista general del dashboard: KPIs, grupos con alertas y exposición por sector" width="100%">
  <br>
  <sub>Vista general: 4 KPIs, reglas de gobernanza, ranking de grupos con alertas <code>CONCENTRACION_ALTA</code> (rojo) y <code>RATING_CRITICO</code> (ámbar), paginador compacto <code>1-15 / 60</code> y EAD por sector</sub>
</p>

<p align="center">
  <img src="docs/img/operaciones-filtradas.png" alt="Operaciones del Grupo Orión con la fila de totales filtrados" width="100%">
  <br>
  <sub>Al pulsar «Grupo Orión»: sus 5 operaciones con EAD, rating y EL, y la fila <b>TOTAL FILTRADO</b> calculada por la API sobre todo el filtro</sub>
</p>

Las capturas son reales y se generan automáticamente con Playwright
([`scripts/capturar_pantallas.py`](scripts/capturar_pantallas.py)) contra el contenedor en marcha.

## Por qué es interesante

- **Spark de verdad, no pandas disfrazado.** Esquema explícito con `StructType` (nunca
  `inferSchema`), transformaciones en **Spark SQL** sobre vistas temporales, agregaciones por grupo y
  sector y **Window Functions** (`Window.partitionBy()`) para pesos y ranking. El mismo código
  escala de 500 a millones de operaciones cambiando el `master` de la `SparkSession`.
- **Formato columnar.** Grupos, sectores y operaciones se escriben en Parquet, legible desde Spark,
  PyArrow, pandas o un *lakehouse*. Los tests leen el Parquet con PyArrow, fuera de Spark.
- **Gobernanza explícita y probada.** Los umbrales son constantes únicas, se publican en el JSON y
  tienen tests en el valor exacto del límite. La interfaz no reimplementa ninguna regla.
- **Reproducible.** Generador con `seed=42`: misma cartera y mismos KPIs en cada ejecución.
- **Todo en Docker.** La JVM que necesita Spark vive en la imagen; los tests se ejecutan dentro del
  contenedor. No hace falta Java ni Python en el host.

## Cómo funciona

### Fórmulas (Basilea)

| Métrica | Fórmula | Nota |
|---|---|---|
| **EAD** — *Exposure at Default* | `GREATEST(importe_bruto_euros − garantia_euros, 0)` | Nunca negativa: si la garantía cubre o supera el importe, la EAD es `0` |
| **EL** — *Expected Loss* | `EAD × PD × LGD` | PD: probabilidad de impago a 12 meses; LGD: severidad. Ambas en `[0, 1]` |
| **Peso en cartera** | `EAD_grupo / SUM(EAD_grupo) OVER ()` | Ventana sin partición (`Window.partitionBy()`) |

Simplificación de la PoC: no se aplican factores de conversión (CCF), *haircuts* ni *netting* (SPEC §1.1).

### Reglas de gobernanza

| Alerta | Se activa si (por grupo empresarial) |
|---|---|
| 🔴 `CONCENTRACION_ALTA` | EAD del grupo **> 10.000.000 €** **o** **> 15 %** de la EAD total de la cartera |
| 🟠 `RATING_CRITICO` | EAD en operaciones con rating `BB-`, `B+`, `B` o `CCC` **> 2.000.000 €** |

Los umbrales son estrictos: un valor exactamente igual al límite no alerta.

### Ejemplos reales de la cartera generada

Cartera completa: **500 operaciones** de **60 grupos**, **492,79 M€** de exposición bruta,
**177,22 M€** de garantías, **317,65 M€** de EAD y **1,95 M€** de pérdida esperada (EL/EAD 0,62 %).
**11 grupos** en alerta: 3 por concentración y 9 por rating crítico.

**1. Garantía mayor que el importe → EAD 0.** La operación `OP-2026-00041` tiene 1.009.574 € de
importe y 1.267.304 € de garantía. Su EAD es `0`, no `−257.730 €`: el exceso de colateral no
compensa el riesgo de otras operaciones. Hay 17 casos así en la cartera.

**2. Grupo Orión: concentración por importe, riesgo de crédito bajo.** 5 operaciones con rating
`BBB` (grado de inversión), todas de la misma sociedad y del sector Infraestructuras:

| | Importe |
|---|---:|
| Exposición bruta | 35.067.530,59 € |
| − Garantías | 5.896.871,62 € |
| **= EAD** | **29.170.658,97 €** |
| Peso en la cartera | 9,18 % |
| Pérdida esperada | 43.578,23 € (0,15 % de la EAD) |

Su peso (9,18 %) está por debajo del 15 %, pero la EAD casi triplica el límite de 10 M€:
**`CONCENTRACION_ALTA`**. Su pérdida esperada es baja, pero un solo grupo acumula el **45,6 %** de
la EAD de todo el sector Infraestructuras (64,01 M€): es un riesgo de **concentración**, no de
calidad crediticia.

**3. Grupo Aldebarán: menos exposición, seis veces más pérdida esperada.** 6 operaciones, todas en
`BB-` (especulativo):

| | Grupo Orión | Grupo Aldebarán |
|---|---:|---:|
| EAD | 29,17 M€ | 24,35 M€ |
| Rating | BBB | BB- |
| PD media ponderada por EAD | 0,27 % | 1,91 % |
| **Pérdida esperada** | **43.578 €** | **268.993 €** |
| EAD especulativa | 0 € | 24,35 M€ |
| Alertas | `CONCENTRACION_ALTA` | `CONCENTRACION_ALTA` + `RATING_CRITICO` |

Con un 17 % menos de exposición, Aldebarán acumula **6,2 veces más EL**, porque su PD es unas siete
veces mayor (la LGD es parecida: 0,56 frente a 0,58). Por ejemplo, `OP-2026-00073`:
`4.244.686 € × 0,016234 × 0,5942 = 40.945 €`. Al tener toda su EAD en `BB-` (24,35 M€ > 2 M€)
salta además **`RATING_CRITICO`**.

**4. Los casos límite.** *Grupo Avior* tiene 9,88 M€ de EAD, a 117.321 € del umbral: sin alerta.
*Grupo Hydra* tiene solo 4,89 M€ (1,54 % de la cartera) y no alerta por concentración, pero toda su
exposición está en rating `B`: **`RATING_CRITICO`** sin concentración. *Grupo Menkar* tiene
0,82 M€ especulativos, por debajo de los 2 M€: sin alerta.

### Arquitectura

```mermaid
flowchart LR
    A["data_generator.py<br/>CSV · 500 operaciones<br/>seed=42"] --> B["SparkSession local[*]<br/>Esquema explícito StructType<br/>mode=FAILFAST"]
    B --> C["Spark SQL<br/>EAD · EL · rating especulativo"]
    C --> D["GROUP BY grupo / sector<br/>Window.partitionBy()<br/>peso · ranking · alertas"]
    D --> E[("Parquet<br/>grupos · sectores · operaciones")]
    D --> F[("resumen_dashboard.json<br/>KPIs · umbrales · ranking")]
    E --> G["FastAPI :8001<br/>/api/v1/operaciones<br/>(PyArrow, paginación, totales)"]
    F --> G
    G --> H["Dashboard web<br/>Tailwind · pestañas · paginador"]
    H -- "POST /api/v1/recalcular" --> B
```

## Inicio rápido (Docker)

Requisitos: Docker Desktop. No hace falta Java ni Python en el host.

```powershell
docker compose up -d --build
```

Abre <http://localhost:8001>. En el primer arranque el contenedor genera la cartera y ejecuta el
pipeline Spark antes de aceptar peticiones (unos segundos). El botón **«Ejecutar Pipeline PySpark»**
vuelve a lanzar el cálculo en vivo.

```powershell
docker compose exec spark-dashboard pytest -v
```

```powershell
docker compose down
```

## Índice

1. [API](#1-api)
2. [Dashboard](#2-dashboard)
3. [Tests (dentro de Docker)](#3-tests-dentro-de-docker)
4. [Desarrollo asistido por IA (Claude Code)](#4-desarrollo-asistido-por-ia-claude-code)
5. [Limitaciones conocidas](#5-limitaciones-conocidas)
6. [Estructura del repositorio](#6-estructura-del-repositorio)

## 1. API

| Método | Ruta | Descripción |
|---|---|---|
| `GET` | `/` | Dashboard |
| `GET` | `/health` | Estado del servicio |
| `GET` | `/api/v1/riesgo-cartera` | Resumen calculado por Spark: KPIs, umbrales, ranking de grupos y sectores |
| `GET` | `/api/v1/operaciones` | Las 500 operaciones con EAD y EL, paginadas y filtrables, con `totales_filtrados` |
| `POST` | `/api/v1/recalcular` | Re-ejecuta el pipeline Spark y devuelve el nuevo resumen |
| `GET` | `/docs`, `/redoc` | Documentación OpenAPI (con la logomarca como favicon) |
| `GET` | `/favicon.ico`, `/favicon.png`, `/favicon.svg` | Icono del producto |

**`GET /health`**

```json
{"status": "ok", "servicio": "pyspark-credit-exposure", "version": "0.5.0", "spark_version": "3.5.3", "datos_disponibles": true}
```

**`GET /api/v1/operaciones`**

| Parámetro | Por defecto | Descripción |
|---|---|---|
| `page` | `1` | Página (desde 1) |
| `page_size` | `20` | Operaciones por página, de 1 a 1000 |
| `offset` | — | Fila inicial (base 0). Si se indica, manda sobre `page`; permite rangos como `45-70` |
| `grupo` | — | Grupo empresarial exacto |
| `search` | — | Texto en ID, contraparte o grupo, sin distinguir mayúsculas ni tildes |

```powershell
curl "http://localhost:8001/api/v1/operaciones?grupo=Grupo%20Ori%C3%B3n"
```

```json
{
  "items": [
    {"id_operacion": "OP-2026-00001", "contraparte": "Orión Industrial S.A.", "grupo_empresarial": "Grupo Orión",
     "sector": "Infraestructuras", "importe_bruto_euros": 7788833.66, "garantia_euros": 1642528.68,
     "exposicion_neta": 6146304.98, "rating_crediticio": "BBB", "perdida_esperada": 9171.30, "es_especulativo": false, "...": "..."}
  ],
  "total": 5, "page": 1, "page_size": 20, "total_pages": 1, "offset": 0,
  "totales_filtrados": {"importe_bruto_euros": 35067530.59, "garantia_euros": 5896871.62,
                        "exposicion_neta": 29170658.97, "perdida_esperada": 43578.23}
}
```

`totales_filtrados` suma **todas** las operaciones que cumplen el filtro, no solo las de la página.

**`POST /api/v1/recalcular`** devuelve `{"estado": "ok", "duracion_segundos": 0.97, "resumen": {…}}`.

Ejecución por pasos, sin dashboard:

```powershell
docker compose exec spark-dashboard python -m src.data_generator
```

```powershell
docker compose exec spark-dashboard python -m src.spark_pipeline
```

## 2. Dashboard

- **4 KPIs:** exposición bruta, EAD, EL (con su ratio sobre la EAD) y grupos en alerta.
- **Pestaña «Grupos Empresariales (60)»:** ranking por EAD, ordenable por columna, con buscador,
  filtro «solo en alerta», barra de concentración y avisos rojo/ámbar con texto. Al pulsar un grupo
  se abre la pestaña de operaciones filtrada por él.
- **Pestaña «Operaciones Individuales (500)»:** ID, contraparte, grupo, sector, importe bruto,
  garantía, EAD, rating (resaltado si es especulativo) y EL, con buscador y fila
  **TOTAL FILTRADO** al pie.
- **Paginador compacto** arriba a la derecha en ambas pestañas: `1-20 / 500` con botones `<` `>`.
  Haz clic en `1-20` para escribir un rango (`41-60`, `1-500`) o una fila inicial (`120`) y pulsa
  `Enter`.
- **Exposición por sector** en barras horizontales con el detalle al pasar el ratón.
- **Logomarca propia:** la cartera como un anillo con el segmento concentrado en ámbar y una
  chispa de Spark en el centro. Aparece en la cabecera, como favicon y en `/docs`.

Para regenerar las capturas (Playwright en un entorno aparte, no en `requirements.txt`):

```powershell
pip install playwright
```

```powershell
python -m playwright install chromium
```

```powershell
python scripts/capturar_pantallas.py
```

## 3. Tests (dentro de Docker)

Spark necesita una JVM, así que los tests se ejecutan **dentro del contenedor**, no en Windows:

```powershell
docker compose exec spark-dashboard pytest -v
```

37 tests, en unos 15 segundos:

| Bloque | Qué cubre |
|---|---|
| E, L | EAD exacta, garantía mayor o igual que el importe → `0.0`, EL = EAD × PD × LGD |
| C, R | Ambas alertas, incluido el valor exacto del umbral (10 M€, 2 M€), la agregación de varias operaciones y que `BB+`/`BB` no cuentan |
| S, G | Esquema estricto (falla con un dato inválido) y generador determinista |
| P | Pipeline extremo a extremo: Parquet leído con PyArrow y JSON coherentes con los KPIs |
| A | Endpoints: `/health`, resumen, recálculo, paginación, `offset`, filtros, totales filtrados, validación (422), logomarca y favicon |

La trazabilidad test ↔ requisito está en [SPEC §6](SPEC.md#6-trazabilidad-de-tests-teststest_pipelinepy).

## 4. Desarrollo asistido por IA (Claude Code)

Este repositorio se ha construido con [Claude Code](https://claude.com/claude-code) como asistente
de desarrollo. La IA escribe y ejecuta; **las decisiones de alcance, de negocio y de riesgo las toma
una persona**, y cada cambio queda atado a la SPEC y a un test.

### Cómo está configurado

- **[`CLAUDE.md`](CLAUDE.md):** contexto que Claude Code lee en cada sesión: la metodología
  Spec-First, los invariantes que no puede romper (fórmulas de Basilea, umbrales de gobernanza,
  esquema estricto, la UI sin reglas de negocio), los comandos de Docker y las convenciones de tests.
- **[`/spec-change`](.claude/commands/spec-change.md):** comando propio que guía cualquier cambio
  por el flujo SPEC → código → tests en Docker → README, y que se detiene a preguntar si un cambio
  rebajaría una alerta.
- **Los tests como barrera:** ningún cambio se da por terminado sin
  `docker compose exec spark-dashboard pytest -v` en verde.

### Casos reales de este proyecto

| Situación | Qué hizo la IA | Resultado |
|---|---|---|
| Spark necesita una JVM y el equipo de desarrollo es Windows | Imagen `python:3.11-slim` + `default-jre-headless` con `JAVA_HOME=/usr/lib/jvm/default-java`, `HEALTHCHECK` con 120 s de arranque y tests ejecutados con `docker compose exec` | Nadie instala Java en local; los tests corren en la misma imagen que sirve el dashboard |
| La `SparkSession` del dashboard y la de los tests chocaban: al cerrar la app de test se habría parado la sesión compartida | Una única sesión por proceso; el dashboard solo detiene la que crea él (`_spark_es_propia`) y los tests inyectan la suya | Tests de API rápidos (sin arrancar una segunda JVM) y sin efectos colaterales |
| El dashboard debía mostrar alertas reales con datos aleatorios | Antes de escribir el pipeline, simuló el generador en Python puro y comprobó cuántos grupos alertaban; inyectó casos deterministas (Orión, Aldebarán, Hydra) | 3 grupos con concentración y 9 con rating crítico; un test exige al menos 2 de cada |
| «Supera los 10 M€»: ¿`>` o `≥`? | Lo fijó como estricto en la SPEC y añadió tests con 10 M€ y 2 M€ exactos | La ambigüedad queda resuelta, documentada y probada |
| Explorar 500 operaciones sin saturar la interfaz | Endpoint paginado que lee el Parquet con PyArrow y lo cachea en memoria hasta el siguiente recálculo, bajo un *lock* para no leer a mitad de una escritura | Respuestas sin lanzar un job de Spark por petición |
| Paginador tipo Odoo con rango editable (`45-70`, `1-500`) | Vio que esos rangos no encajaban en `page`/`page_size ≤ 100` y propuso un parámetro `offset` y subir el límite a 1000, compatible con lo anterior (SPEC 0.4.0) | Cualquier rango es navegable y las llamadas anteriores siguen funcionando |
| Fila de totales al pie de las operaciones filtradas | La calculó en el backend sobre **todo** el filtro (`totales_filtrados`, `math.fsum`), no en JavaScript sobre la página visible; un test comprueba que es igual en las páginas 1, 2 y 99 | La UI sigue sin reglas de negocio y el total no cambia al paginar |
| Las cifras de un enunciado para este README (Orión: 34,07 M€ brutos y 4,90 M€ de garantías) no cuadraban con la cartera | Consultó la API y usó los valores reales (35,07 M€ y 5,90 M€; la EAD de 29,17 M€ sí coincidía) | Los ejemplos del README se pueden reproducir con `seed=42` |
| Se pidió un estilo visual con la marca de un banco real | Mantuvo la norma del laboratorio: estilo corporativo propio, sin marcas ni logotipos de entidades reales | Proyecto publicable sin usos de marca |

### Qué no se delega en la IA

- Cambiar las fórmulas de Basilea, los umbrales o la lista de ratings especulativos.
- Dar por bueno un resultado sin haber visto los tests en verde dentro de Docker.
- Publicar (commit y push) sin que lo pida la persona.

## 5. Limitaciones conocidas

- **Prueba de concepto:** EAD simplificada (sin CCF, *haircuts* ni *netting*); PD y LGD sintéticas.
- Spark corre en modo `local[*]` dentro de un contenedor: demuestra el modelo de programación, no
  un clúster. Para escalar basta con apuntar la `SparkSession` a un *master* distribuido.
- La cartera se regenera en cada arranque del contenedor (no hay volumen de datos). Para copiarla al
  host: `docker compose cp spark-dashboard:/app/data ./data`.
- Sin autenticación: pensado para uso local.

## 6. Estructura del repositorio

```
pyspark-credit-exposure/
├── SPEC.md                      Especificación (fuente de verdad, Spec-First)
├── CLAUDE.md                    Instrucciones e invariantes para Claude Code
├── .claude/commands/
│   └── spec-change.md           Comando /spec-change (SPEC → código → tests → README)
├── Dockerfile                   python:3.11-slim + default-jre-headless (JVM para Spark)
├── docker-compose.yml           Servicio spark-dashboard en el puerto 8001
├── requirements.txt
├── pytest.ini
├── src/
│   ├── data_generator.py        Cartera sintética reproducible (500 operaciones, seed=42)
│   ├── spark_pipeline.py        Motor ETL: PySpark + Spark SQL + Window Functions
│   ├── dashboard.py             API y dashboard FastAPI
│   └── static/
│       ├── index.html           Interfaz web (Tailwind)
│       └── img/                 Logomarca (logo.svg, logo-oscuro.svg), icono y favicon.png
├── tests/test_pipeline.py       Tests unitarios, de pipeline y de API
├── scripts/
│   └── capturar_pantallas.py    Capturas del README con Playwright (herramienta de desarrollo)
└── docs/img/                    Capturas del dashboard
```

`data/` (CSV, Parquet y JSON generados) está en `.gitignore`: se regenera en cada arranque.
