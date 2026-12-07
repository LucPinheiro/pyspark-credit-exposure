# SPEC — PySpark Credit Exposure (PoC)

> Metodología: **Spec-First / Spec-Driven Development**. Este documento es la fuente de verdad.
> Cualquier cambio de comportamiento se refleja aquí **antes** de tocar el código o los tests.

| Campo | Valor |
|---|---|
| Servicio | `pyspark-credit-exposure` |
| Versión de la spec | `0.5.0` |
| Ámbito | Prueba de Concepto (no productivo). Proyecto personal, no afiliado a ninguna entidad financiera ni basado en información interna. Todos los datos son **sintéticos** y los nombres de grupos y contrapartes, **ficticios**. |
| Stack | Python 3.11, Apache Spark 3.5.3 (PySpark + Spark SQL), Parquet, FastAPI, Uvicorn, PyArrow, pytest, Docker (JRE) |

### Historial de cambios
| Versión | Cambio |
|---|---|
| 0.5.0 | **Logomarca propia** del producto (§3.4.3): icono (cartera en anillo con el segmento concentrado en ámbar y una chispa de Spark) y logotipo horizontal en versión clara y oscura. Se usa en la cabecera del dashboard, como favicon del dashboard y de `/docs` y `/redoc`, y en el README. Nuevas rutas `GET /favicon.ico`, `/favicon.png`, `/favicon.svg` y ficheros estáticos en `/static/…`. API `0.5.0`. |
| 0.4.1 | Documentación y gobernanza del desarrollo asistido por IA: `CLAUDE.md`, comando `/spec-change`, capturas reales del dashboard generadas con Playwright (`scripts/capturar_pantallas.py`, herramienta de desarrollo fuera de `requirements.txt`) y README con ejemplos reales de la cartera. Sin cambios de comportamiento; la API sigue en `0.4.0`. |
| 0.4.0 | **Paginador compacto** arriba a la derecha de la tabla en ambas pestañas: rango `1-20 / 500` editable al hacer clic (rango arbitrario o fila inicial) y botones `<` `>`; se retiran los botones *Anterior / Siguiente*, el texto «Mostrando…» y el selector `10 / 20 / 50` (§3.4.2). `GET /api/v1/operaciones` admite `offset` para rangos que no caen en límite de página y `page_size` hasta `1000`; la respuesta incluye `offset` (§3.4.1). API `0.4.0`. |
| 0.3.0 | `GET /api/v1/operaciones` devuelve `totales_filtrados`: sumas de importe bruto, garantía, EAD y EL sobre **todas** las operaciones que cumplen el filtro, no solo la página (§3.4.1). La tabla de operaciones muestra una fila «TOTAL FILTRADO (N operaciones)» en el pie (§3.4.2). API `0.3.0`. |
| 0.2.0 | **Exploración de operaciones individuales**: el pipeline guarda las 500 operaciones calculadas en `operaciones_procesadas.parquet` (§3.3) y el nuevo endpoint `GET /api/v1/operaciones` las sirve paginadas y filtradas por grupo o búsqueda (§3.4.1). Interfaz con pestañas «Grupos Empresariales» (paginada de 15 en 15) y «Operaciones Individuales»; al pulsar un grupo se abre su lista de operaciones (§3.4.2). API `0.2.0`. |
| 0.1.0 | Versión inicial: generador sintético (500 operaciones), pipeline PySpark (EAD, EL, concentración por grupo y sector, alertas de gobernanza), salida Parquet + JSON, dashboard FastAPI en el puerto `8001` y tests ejecutados dentro de Docker. API `0.1.0`. |

---

## 1. Caso de negocio (CIB)

En Banca Corporativa y de Inversión, el área de Riesgos necesita una foto diaria de la cartera
crediticia corporativa: cuánto se pierde si una contraparte quiebra, dónde se concentra el riesgo
y qué grupos exceden los límites internos. Con miles de operaciones y varias fuentes, el cálculo se
hace en **batch distribuido**.

La PoC procesa con **Apache Spark** (API de DataFrames + **Spark SQL**) una cartera de operaciones
crediticias y calcula:

### 1.1 Exposición Neta — EAD (*Exposure at Default*)

```
exposicion_neta = GREATEST(importe_bruto_euros - garantia_euros, 0)
```

Importe expuesto tras descontar colaterales y garantías. **Nunca es negativa**: si la garantía
cubre o supera el importe bruto, la exposición neta es `0.0` (la sobrecolateralización no genera
exposición negativa ni compensa a otras operaciones).

> Simplificación de la PoC: en Basilea la EAD incluye también factores de conversión de crédito
> (CCF) para importes no dispuestos y *haircuts* sobre el colateral. Aquí `importe_bruto_euros` ya
> se considera dispuesto y `garantia_euros` ya viene valorada tras *haircuts*.

### 1.2 Pérdida Esperada — EL (*Expected Loss*)

```
perdida_esperada = exposicion_neta * pd_estimada * lgd_estimada
```

Fórmula estándar de Basilea (`EL = EAD × PD × LGD`), con `PD` (probabilidad de impago a 12 meses)
y `LGD` (severidad) expresadas en tanto por uno, en `[0, 1]`.

### 1.3 Concentración de riesgo

- **Por grupo empresarial (contraparte económica):** suma de la exposición neta de todas las
  operaciones de las sociedades de un mismo `grupo_empresarial`, y su **peso** sobre la exposición
  neta total de la cartera, calculado con una *Window Function* sin partición
  (`Window.partitionBy()`):
  `peso_cartera = exposicion_neta_grupo / SUM(exposicion_neta_grupo) OVER ()`.
- **Por sector económico:** misma agregación por `sector`.

Si la exposición neta total es `0`, todos los pesos son `0.0` (sin división por cero).

### 1.4 Fuera de alcance
Decisión de crédito, pricing, cálculo de capital regulatorio (RWA), CCF, *netting*, *haircuts*,
datos reales y persistencia histórica. El servicio **informa y alerta**; no aprueba ni deniega.

---

## 2. Reglas de gobernanza bancaria (obligatorias)

Se evalúan **por grupo empresarial**, después de agregar. Los umbrales son estrictos (`>`):
un valor exactamente igual al umbral **no** dispara la alerta.

| Alerta | Columna booleana | Condición |
|---|---|---|
| `CONCENTRACION_ALTA` | `alerta_concentracion` | `exposicion_neta_grupo > 10.000.000 €` **O** `peso_cartera > 0,15` (15 % de la exposición neta total) |
| `RATING_CRITICO` | `alerta_rating_critico` | `exposicion_especulativa_grupo > 2.000.000 €`, donde `exposicion_especulativa_grupo` es la suma de la exposición neta de las operaciones del grupo con rating en `{BB-, B+, B, CCC}` |

- La lista de ratings especulativos de la regla es **exactamente** `BB-`, `B+`, `B`, `CCC`
  (definida por el área de Riesgos para esta PoC; `BB+` y `BB` no cuentan).
- Las alertas son acumulables: un grupo puede tener las dos.
- `grupos_en_alerta` = número de grupos con al menos una alerta.
- Los umbrales viven en una única constante del pipeline (`src/spark_pipeline.py`) y se publican
  en el resumen JSON (`umbrales`) para que el dashboard los muestre sin reimplementarlos.
- **El dashboard no aplica reglas de negocio**: solo muestra las alertas calculadas por Spark.

---

## 3. Arquitectura

```
data_generator.py ──► data/raw/cartera_cib.csv
                              │  (esquema estricto StructType, sin inferSchema)
                              ▼
spark_pipeline.py  (SparkSession local[*], shuffle.partitions=4)
   ├─ Spark SQL: EAD, EL, flag especulativo por operación   (vista temporal `operaciones`)
   ├─ Spark SQL: agregación por grupo y por sector           (vistas `operaciones_calculadas`)
   ├─ Window.partitionBy(): peso sobre la cartera + ranking
   ├─ alerta_concentracion / alerta_rating_critico
   ├─► data/processed/exposicion_grupos.parquet
   ├─► data/processed/exposicion_sectores.parquet
   ├─► data/processed/operaciones_procesadas.parquet
   └─► data/processed/resumen_dashboard.json
                              │
                              ▼
dashboard.py (FastAPI :8001) ──► src/static/index.html (Tailwind vía CDN)
```

### 3.1 Datos de entrada — `data/raw/cartera_cib.csv`

CSV con cabecera, separador `,`, decimales con punto. Esquema estricto (`StructType`); una fila que
no cumpla el esquema hace fallar la lectura (`mode=FAILFAST`), nunca se descarta en silencio.

| Campo | Tipo | Descripción |
|---|---|---|
| `id_operacion` | string | Identificador único (`OP-2026-00001`) |
| `contraparte` | string | Sociedad acreditada (ficticia) |
| `grupo_empresarial` | string | Grupo económico al que pertenece la contraparte |
| `sector` | string | Sector económico |
| `pais` | string | País de riesgo |
| `importe_bruto_euros` | double | Importe dispuesto (≥ 0) |
| `garantia_euros` | double | Colateral/garantía valorada (≥ 0) |
| `rating_crediticio` | string | Escala `AAA` … `CCC` |
| `pd_estimada` | double | PD 12 meses, `[0, 1]` |
| `lgd_estimada` | double | LGD, `[0, 1]` |

### 3.2 Generador sintético — `src/data_generator.py`

- **500 operaciones**, semilla fija **`seed=42`** (mismo fichero byte a byte en cada ejecución).
- ~60 grupos empresariales ficticios con 1–5 sociedades cada uno; la PD depende del rating
  (con ruido acotado) y la LGD, del grado de cobertura de la garantía.
- Incluye un ~5 % de operaciones **sobrecolateralizadas** (garantía > importe) para ejercitar el
  caso borde de la EAD.
- Inyecta casos de gobernanza deterministas para que el dashboard muestre alertas reales:
  al menos **2 grupos** con `CONCENTRACION_ALTA` y al menos **2 grupos** con `RATING_CRITICO`
  (uno de ellos con ambas).
- Solo usa la librería estándar (`random`, `csv`).

### 3.3 Pipeline — `src/spark_pipeline.py`

- `crear_spark_session()`: `local[*]`, `spark.sql.shuffle.partitions=4`, UI de Spark desactivada,
  zona horaria UTC.
- `leer_cartera()`: `spark.read.csv` con `schema=ESQUEMA_CARTERA`, `header=True`, `mode=FAILFAST`.
- `calcular_metricas_operacion()`, `agregar_por_grupo()`, `agregar_por_sector()`: transformaciones
  con `createOrReplaceTempView` + `spark.sql`, y `Window.partitionBy()` para pesos y ranking.
- `ejecutar_pipeline()`: orquesta, escribe Parquet (`mode=overwrite`) y el resumen JSON
  (escritura atómica: fichero temporal + `os.replace`).

Salidas:

| Fichero | Contenido (columnas principales) |
|---|---|
| `exposicion_grupos.parquet` | `ranking`, `grupo_empresarial`, `sector_principal`, `num_operaciones`, `num_contrapartes`, `importe_bruto_euros`, `garantia_euros`, `exposicion_neta`, `perdida_esperada`, `exposicion_especulativa`, `peso_cartera`, `alerta_concentracion`, `alerta_rating_critico` |
| `exposicion_sectores.parquet` | `sector`, `num_operaciones`, `num_grupos`, `importe_bruto_euros`, `exposicion_neta`, `perdida_esperada`, `peso_cartera` |
| `operaciones_procesadas.parquet` | Las columnas de entrada (§3.1) + `exposicion_neta`, `perdida_esperada`, `es_especulativo`; una fila por operación, ordenadas por `id_operacion` |
| `resumen_dashboard.json` | `generado_en`, `version`, `umbrales`, `kpis`, `grupos` (ranking completo con `alertas: [...]`), `sectores` |

`kpis`: `num_operaciones`, `num_grupos`, `exposicion_bruta_total`, `garantias_total`,
`exposicion_neta_total`, `perdida_esperada_total`, `ratio_el_ead`, `grupos_en_alerta`,
`grupos_alerta_concentracion`, `grupos_alerta_rating_critico`.

### 3.4 Dashboard — `src/dashboard.py` + `src/static/index.html`

| Método | Ruta | Respuesta |
|---|---|---|
| `GET` | `/` | Dashboard HTML |
| `GET` | `/favicon.ico`, `/favicon.png` | Icono en PNG 64×64 (`/favicon.ico` es la ruta que piden los navegadores por defecto) |
| `GET` | `/favicon.svg` | Icono vectorial |
| `GET` | `/static/…` | Ficheros estáticos de la interfaz (`img/logo.svg`, `img/logo-oscuro.svg`, `img/icono.svg`…) |
| `GET` | `/docs`, `/redoc` | Documentación OpenAPI con la logomarca como favicon |
| `GET` | `/health` | `{"status": "ok", "servicio": "pyspark-credit-exposure", "version": "0.5.0", "spark_version": "3.5.3", "datos_disponibles": true}` |
| `GET` | `/api/v1/riesgo-cartera` | Contenido de `resumen_dashboard.json` (503 si aún no existe) |
| `GET` | `/api/v1/operaciones` | Operaciones individuales paginadas y filtradas (§3.4.1) |
| `POST` | `/api/v1/recalcular` | Re-ejecuta el pipeline Spark (genera el CSV si falta) y devuelve `{"estado": "ok", "duracion_segundos": …, "resumen": {…}}` |

- Al arrancar, si falta `resumen_dashboard.json` o algún Parquet, ejecuta `data_generator` +
  `spark_pipeline` automáticamente.
- Una única `SparkSession` por proceso; las ejecuciones del pipeline se serializan con un *lock*.
- El directorio de datos es configurable con `CREDIT_EXPOSURE_DATA_DIR` (por defecto `data`).
- Interfaz: 4 tarjetas KPI (Exposición Bruta, EAD, EL, Grupos en Alerta), tabla con pestañas
  (§3.4.2), desglose por sector en barras horizontales con tooltip y botón «Ejecutar Pipeline
  PySpark». Estilo corporativo sobrio (azul marino) **sin logotipos ni marcas de entidades reales**.

#### 3.4.3 Logomarca

- **Icono** (`src/static/img/icono.svg`): cuadrado azul marino `#0B1F3A` con esquinas redondeadas
  (misma familia visual que `contract-risk-analyzer`); dentro, la cartera como un **anillo** de tres
  segmentos (`#1D5FA8`, `#9CC3EE` y uno en ámbar `#F2A93B` que representa la concentración) y una
  **chispa** blanca de cuatro puntas en el centro (Spark). Debe reconocerse a 16 px.
- **Logotipo horizontal**: icono + «PySpark Credit Exposure» + «CORPORATE & INVESTMENT BANKING».
  `logo.svg` para fondos claros y `logo-oscuro.svg` para fondos oscuros (texto claro).
- **Favicon**: `favicon.svg` (navegadores modernos) y `favicon.png` 64×64 rasterizado desde el SVG;
  el dashboard declara ambos y `/docs` y `/redoc` usan el PNG.
- Es una marca propia y ficticia: no reproduce logotipos ni colores corporativos de entidades reales.

#### 3.4.1 `GET /api/v1/operaciones`

| Parámetro | Tipo | Por defecto | Regla |
|---|---|---|---|
| `page` | int | `1` | `≥ 1` |
| `page_size` | int | `20` | `1 … 1000` (número de operaciones devueltas) |
| `offset` | int \| null | `null` | `≥ 0`. Si se indica, la página empieza en esa fila (base 0) e **ignora** `page`; permite rangos como `45-70` |
| `grupo` | str \| null | `null` | Coincidencia **exacta** con `grupo_empresarial` |
| `search` | str \| null | `null` | Subcadena **sin distinguir mayúsculas ni tildes** en `id_operacion`, `contraparte` o `grupo_empresarial` |

- Fuente: `operaciones_procesadas.parquet`, leído con PyArrow (sin lanzar un job de Spark por
  petición) y mantenido en memoria hasta el siguiente recálculo. Orden: `id_operacion` ascendente.
- Los filtros se combinan (AND). Un parámetro vacío equivale a no filtrar.
- Respuesta: `{"items": [...], "total": 500, "page": 1, "page_size": 20, "total_pages": 25, "offset": 0, "totales_filtrados": {...}}`.
  `total` es el número de operaciones **tras filtrar**; `total_pages = ceil(total / page_size)`
  (`0` si no hay resultados). Con `offset`, `page = offset // page_size + 1`; sin él,
  `offset = (page − 1) × page_size`. Una página o un `offset` posteriores al final devuelven
  `items: []`, no un error.
- Cada `item`: `id_operacion`, `contraparte`, `grupo_empresarial`, `sector`, `pais`,
  `importe_bruto_euros`, `garantia_euros`, `exposicion_neta`, `rating_crediticio`, `pd_estimada`,
  `lgd_estimada`, `perdida_esperada`, `es_especulativo`.
- `totales_filtrados`: `importe_bruto_euros`, `garantia_euros`, `exposicion_neta` y
  `perdida_esperada`, sumados (con `math.fsum`, redondeados a céntimos) sobre **todas** las
  operaciones que cumplen los filtros, independientemente de la página. Sin filtros coinciden con
  los KPIs de la cartera; sin resultados valen `0.0`.
- Parámetros fuera de rango → `422`. Datos aún no disponibles → `503`.

#### 3.4.2 Tabla con pestañas

- **«Grupos Empresariales (N)»**: la vista agregada (ordenable, búsqueda, «solo en alerta», *badges*
  rojo `CONCENTRACION_ALTA` y ámbar `RATING_CRITICO` con texto), paginada en el navegador
  (**15** filas por defecto). Pulsar un grupo abre la pestaña de operaciones filtrada por ese grupo.
- **«Operaciones Individuales (N)»**: consume `GET /api/v1/operaciones` y muestra ID Operación,
  Contraparte, Grupo, Sector, Importe Bruto, Garantía, EAD, Rating y EL. Buscador por empresa o
  grupo y filtro de grupo visible y eliminable; **20** filas por defecto, paginadas por la API
  (`offset` + `page_size`). Pie de tabla destacado
  «TOTAL FILTRADO (N operaciones)» con las sumas de `totales_filtrados` (con céntimos) bajo las
  columnas Importe Bruto, Garantía, EAD y EL; la interfaz no recalcula sumas. El rating especulativo se
  resalta según `es_especulativo` devuelto por la API (la interfaz no reimplementa la regla).
- **Paginador compacto** (mismo componente en ambas pestañas), arriba a la derecha de la tabla junto
  al buscador y los filtros:
  - Texto `inicio-fin / total` (p. ej. `1-20 / 500`, `1-15 / 60`); `0-0 / 0` si no hay resultados.
  - Al hacer clic en `inicio-fin` se convierte en un `<input>`. Se acepta `a-b` (rango: fila
    inicial `a`, tamaño `b − a + 1`) o un número `n` (fila inicial, se conserva el tamaño). `Enter`
    o perder el foco aplica; `Escape` cancela; una entrada no válida se descarta. `b` se recorta al
    total y `a` a `[1, total]`; en operaciones el tamaño máximo es `1000` (límite de la API).
  - Botones cuadrados con iconos `<` y `>` (sin texto), con `aria-label`; avanzan o retroceden un
    tamaño de página y se deshabilitan en el primer y en el último tramo.
  - Cambiar búsqueda, filtros u orden vuelve a la fila 1 conservando el tamaño.

### 3.5 Despliegue

- `Dockerfile` sobre `python:3.11-slim` + `default-jre-headless` (JVM para Spark),
  `JAVA_HOME=/usr/lib/jvm/default-java`, usuario sin privilegios, `HEALTHCHECK` sobre `/health`.
- `docker-compose.yml` (`name: pyspark-credit-exposure`), servicio `spark-dashboard`,
  `8001:8001`, `restart: unless-stopped`.
- Los tests se ejecutan **dentro del contenedor** (`docker compose exec spark-dashboard pytest -v`),
  no en Windows local (Spark necesita JVM).

---

## 4. Requisitos no funcionales

- Reproducibilidad: misma semilla → mismo CSV → mismos KPIs.
- Esquema estricto: prohibido `inferSchema=True`.
- Sin red en tests; la `SparkSession` de test es de sesión (`local[2]`).
- Idioma de código, comentarios, mensajes y documentación: español.

---

## 5. Dependencias (`requirements.txt`)

`pyspark==3.5.3`, `fastapi>=0.110.0`, `uvicorn>=0.29.0`, `pyarrow>=15.0.0`, `pytest==8.3.5`,
`httpx>=0.27.0`. Sistema: JRE (`default-jre-headless`).

---

## 6. Trazabilidad de tests (`tests/test_pipeline.py`)

| ID | Requisito | Test |
|---|---|---|
| E1 | §1.1 EAD = bruto − garantía | `test_e1_exposicion_neta_exacta` |
| E2 | §1.1 garantía > bruto → `0.0`, nunca negativa | `test_e2_garantia_supera_importe_da_cero` |
| E3 | §1.1 garantía = bruto → `0.0` | `test_e3_garantia_igual_importe_da_cero` |
| L1 | §1.2 EL = EAD × PD × LGD | `test_l1_perdida_esperada_exacta` |
| L2 | §1.2 EAD = 0 → EL = 0 | `test_l2_perdida_esperada_cero_sin_exposicion` |
| C1 | §2 `CONCENTRACION_ALTA` por > 10 M€ (peso < 15 %) | `test_c1_concentracion_por_importe_absoluto` |
| C2 | §2 `CONCENTRACION_ALTA` por > 15 % (importe < 10 M€) | `test_c2_concentracion_por_peso_en_cartera` |
| C3 | §2 umbral estricto: exactamente 10 M€ no alerta | `test_c3_umbral_exacto_no_alerta` |
| C4 | §1.3 agregación de varias operaciones del grupo | `test_c4_agregacion_de_operaciones_del_grupo` |
| C5 | §1.3 pesos suman 1 y cartera vacía de exposición → peso 0 | `test_c5_pesos_suman_uno`, `test_c5_cartera_sin_exposicion_peso_cero` |
| R1 | §2 `RATING_CRITICO` especulativo > 2 M€ | `test_r1_rating_critico_especulativo` |
| R2 | §2 grado de inversión y `BB+`/`BB` no cuentan | `test_r2_rating_no_especulativo_no_alerta` |
| R3 | §2 solo suma la parte especulativa; 2 M€ exactos no alertan | `test_r3_solo_cuenta_exposicion_especulativa`, `test_r3_umbral_exacto_rating` |
| S1 | §3.1 esquema estricto, FAILFAST ante dato inválido | `test_s1_esquema_estricto_falla_con_dato_invalido` |
| G1 | §3.2 generador: 500 filas, ids únicos, determinista | `test_g1_generador_determinista` |
| P1 | §3.3 pipeline extremo a extremo: Parquet (grupos, sectores y 500 operaciones) + JSON coherentes, ≥ 2 grupos por alerta | `test_p1_pipeline_extremo_a_extremo` |
| A1 | §3.4 `GET /health` | `test_a1_health` |
| A2 | §3.4 `GET /api/v1/riesgo-cartera` | `test_a2_riesgo_cartera` |
| A3 | §3.4 `POST /api/v1/recalcular` | `test_a3_recalcular` |
| A4 | §3.4 `GET /` sirve el dashboard | `test_a4_dashboard_html` |
| A5 | §3.4.1 paginación: tamaños, `total_pages`, última página parcial, páginas sin solapes y página fuera de rango | `test_a5_operaciones_paginacion` |
| A6 | §3.4.1 filtros `grupo` (exacto) y `search` (sin mayúsculas ni tildes), combinados | `test_a6_operaciones_filtros` |
| A7 | §3.4.1 parámetros fuera de rango → 422 (`page_size` 0 y 1001, `page` 0, `offset` −1) | `test_a7_operaciones_validacion` |
| A9 | §3.4.1 `offset`: rango arbitrario `45-70`, prioridad sobre `page`, `page_size` 500 devuelve toda la cartera y `offset` fuera de rango → `[]` | `test_a9_operaciones_offset` |
| A10 | §3.4.3 favicon (`.ico`, `.png`, `.svg`), logotipos en `/static/img/`, enlace del favicon en el dashboard y en `/docs` y `/redoc` | `test_a10_logomarca_y_favicon` |
| A8 | §3.4.1 `totales_filtrados` sobre todo el filtro (no la página), iguales a los KPIs sin filtro y `0.0` sin resultados | `test_a8_operaciones_totales_filtrados` |
