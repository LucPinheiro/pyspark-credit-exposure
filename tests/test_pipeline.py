"""Tests del pipeline PySpark y del dashboard (SPEC §6). Se ejecutan dentro de Docker (JVM)."""

from __future__ import annotations

import json

import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient
from pyspark.sql import SparkSession

from src import dashboard, data_generator
from src.spark_pipeline import (
    ESQUEMA_CARTERA,
    NOMBRE_GRUPOS_PARQUET,
    NOMBRE_OPERACIONES_PARQUET,
    NOMBRE_RESUMEN_JSON,
    NOMBRE_SECTORES_PARQUET,
    agregar_por_grupo,
    calcular_metricas_operacion,
    crear_spark_session,
    ejecutar_pipeline,
    leer_cartera,
)

M = 1_000_000.0


# --- Fixtures ----------------------------------------------------------------------------------

@pytest.fixture(scope="session")
def spark() -> SparkSession:
    sesion = crear_spark_session("tests-pyspark-credit-exposure", master="local[2]")
    yield sesion
    sesion.stop()


def _op(id_op: str, grupo: str, bruto: float, garantia: float = 0.0, rating: str = "BBB",
        pd: float = 0.01, lgd: float = 0.45, sector: str = "Energía") -> tuple:
    return (id_op, f"{grupo} S.A.", grupo, sector, "España", bruto, garantia, rating, pd, lgd)


def _operaciones(spark: SparkSession, filas: list[tuple]):
    return calcular_metricas_operacion(spark.createDataFrame(filas, ESQUEMA_CARTERA))


def _grupos(spark: SparkSession, filas: list[tuple]) -> dict[str, dict]:
    return {f["grupo_empresarial"]: f.asDict() for f in agregar_por_grupo(_operaciones(spark, filas)).collect()}


def _cartera_de_relleno(n: int, importe: float) -> list[tuple]:
    """N grupos pequeños de grado de inversión para diluir pesos."""
    return [_op(f"R{i}", f"Grupo Relleno {i}", importe) for i in range(n)]


# --- 1. Exposición neta (EAD) ------------------------------------------------------------------

def test_e1_exposicion_neta_exacta(spark):
    fila = _operaciones(spark, [_op("1", "Grupo A", 5_000_000.0, 1_500_000.0)]).first()
    assert fila["exposicion_neta"] == 3_500_000.0


def test_e2_garantia_supera_importe_da_cero(spark):
    fila = _operaciones(spark, [_op("1", "Grupo A", 1_000_000.0, 1_250_000.0)]).first()
    assert fila["exposicion_neta"] == 0.0
    assert isinstance(fila["exposicion_neta"], float)


def test_e3_garantia_igual_importe_da_cero(spark):
    fila = _operaciones(spark, [_op("1", "Grupo A", 2_000_000.0, 2_000_000.0)]).first()
    assert fila["exposicion_neta"] == 0.0


# --- 2. Pérdida esperada (EL) ------------------------------------------------------------------

def test_l1_perdida_esperada_exacta(spark):
    fila = _operaciones(spark, [_op("1", "Grupo A", 4_000_000.0, 1_000_000.0, pd=0.02, lgd=0.45)]).first()
    assert fila["perdida_esperada"] == pytest.approx(3_000_000.0 * 0.02 * 0.45, rel=1e-12)  # 27.000 €


def test_l2_perdida_esperada_cero_sin_exposicion(spark):
    fila = _operaciones(spark, [_op("1", "Grupo A", 1_000_000.0, 3_000_000.0, pd=0.18, lgd=0.6)]).first()
    assert fila["perdida_esperada"] == 0.0


# --- 3. Gobernanza: CONCENTRACION_ALTA ---------------------------------------------------------

def test_c1_concentracion_por_importe_absoluto(spark):
    # 12 M€ sobre una cartera de 12 + 100 M€ → peso ≈ 10,7 % (< 15 %), pero > 10 M€.
    grupos = _grupos(spark, [_op("1", "Grupo Grande", 12 * M)] + _cartera_de_relleno(20, 5 * M))
    g = grupos["Grupo Grande"]
    assert g["peso_cartera"] < 0.15
    assert g["alerta_concentracion"] is True
    assert all(not v["alerta_concentracion"] for k, v in grupos.items() if k != "Grupo Grande")


def test_c2_concentracion_por_peso_en_cartera(spark):
    # 3 M€ sobre 3 + 10 M€ → peso ≈ 23 % (> 15 %), aunque está muy por debajo de 10 M€.
    grupos = _grupos(spark, [_op("1", "Grupo Mediano", 3 * M)] + _cartera_de_relleno(10, 1 * M))
    g = grupos["Grupo Mediano"]
    assert g["exposicion_neta"] < 10 * M
    assert g["peso_cartera"] == pytest.approx(3 / 13)
    assert g["alerta_concentracion"] is True
    assert grupos["Grupo Relleno 0"]["alerta_concentracion"] is False  # ≈ 7,7 %


def test_c3_umbral_exacto_no_alerta(spark):
    # Exactamente 10 M€ y peso ≈ 9 %: el umbral es estricto (>), no alerta.
    grupos = _grupos(spark, [_op("1", "Grupo Límite", 10 * M)] + _cartera_de_relleno(20, 5 * M))
    assert grupos["Grupo Límite"]["exposicion_neta"] == 10 * M
    assert grupos["Grupo Límite"]["alerta_concentracion"] is False


def test_c4_agregacion_de_operaciones_del_grupo(spark):
    # Dos operaciones de 6 M€ (cada una < 10 M€) suman 12 M€ en el grupo → alerta.
    filas = [_op("1", "Grupo Doble", 6 * M), _op("2", "Grupo Doble", 7 * M, 1 * M)]
    grupos = _grupos(spark, filas + _cartera_de_relleno(30, 5 * M))
    g = grupos["Grupo Doble"]
    assert g["num_operaciones"] == 2
    assert g["exposicion_neta"] == 12 * M
    assert g["alerta_concentracion"] is True
    assert g["ranking"] == 1


def test_c5_pesos_suman_uno(spark):
    grupos = _grupos(spark, [_op("1", "Grupo A", 3 * M), _op("2", "Grupo B", 1 * M, 0.5 * M)]
                     + _cartera_de_relleno(5, 2 * M))
    assert sum(g["peso_cartera"] for g in grupos.values()) == pytest.approx(1.0)


def test_c5_cartera_sin_exposicion_peso_cero(spark):
    grupos = _grupos(spark, [_op("1", "Grupo A", 1 * M, 2 * M), _op("2", "Grupo B", 1 * M, 1 * M)])
    assert all(g["peso_cartera"] == 0.0 for g in grupos.values())
    assert all(not g["alerta_concentracion"] for g in grupos.values())


# --- 4. Gobernanza: RATING_CRITICO -------------------------------------------------------------

def test_r1_rating_critico_especulativo(spark):
    filas = [_op("1", "Grupo Spec", 1.5 * M, rating="B+"), _op("2", "Grupo Spec", 1.0 * M, rating="CCC")]
    g = _grupos(spark, filas + _cartera_de_relleno(30, 5 * M))["Grupo Spec"]
    assert g["exposicion_especulativa"] == 2.5 * M
    assert g["alerta_rating_critico"] is True
    assert g["alerta_concentracion"] is False


@pytest.mark.parametrize("rating", ["AAA", "A", "BBB-", "BB+", "BB"])
def test_r2_rating_no_especulativo_no_alerta(spark, rating):
    g = _grupos(spark, [_op("1", "Grupo IG", 5 * M, rating=rating)] + _cartera_de_relleno(30, 5 * M))["Grupo IG"]
    assert g["exposicion_especulativa"] == 0.0
    assert g["alerta_rating_critico"] is False


def test_r3_solo_cuenta_exposicion_especulativa(spark):
    # 1,5 M€ en B (especulativo) + 3 M€ en BBB: solo cuentan los 1,5 M€ → sin alerta.
    filas = [_op("1", "Grupo Mixto", 1.5 * M, rating="B"), _op("2", "Grupo Mixto", 3 * M, rating="BBB")]
    g = _grupos(spark, filas + _cartera_de_relleno(30, 5 * M))["Grupo Mixto"]
    assert g["exposicion_especulativa"] == 1.5 * M
    assert g["alerta_rating_critico"] is False


def test_r3_umbral_exacto_rating(spark):
    # 3 M€ brutos con 1 M€ de garantía → 2 M€ netos exactos en BB-: no supera el umbral.
    g = _grupos(spark, [_op("1", "Grupo BB", 3 * M, 1 * M, rating="BB-")] + _cartera_de_relleno(30, 5 * M))["Grupo BB"]
    assert g["exposicion_especulativa"] == 2 * M
    assert g["alerta_rating_critico"] is False


# --- Esquema, generador y pipeline extremo a extremo ---------------------------------------------

def test_s1_esquema_estricto_falla_con_dato_invalido(spark, tmp_path):
    ruta = tmp_path / "invalido.csv"
    ruta.write_text(
        ",".join(data_generator.COLUMNAS) + "\n"
        "OP-1,Soc A,Grupo A,Energía,España,NO_ES_UN_NUMERO,0,BBB,0.01,0.45\n",
        encoding="utf-8",
    )
    with pytest.raises(Exception):
        leer_cartera(spark, ruta).collect()


def test_g1_generador_determinista(tmp_path):
    a = data_generator.generar_csv(tmp_path / "a.csv")
    b = data_generator.generar_csv(tmp_path / "b.csv")
    assert a.read_bytes() == b.read_bytes()
    ops = data_generator.generar_operaciones()
    assert len(ops) == 500
    assert len({o["id_operacion"] for o in ops}) == 500
    assert any(o["garantia_euros"] > o["importe_bruto_euros"] for o in ops)  # caso borde presente
    assert all(0 <= o["pd_estimada"] <= 1 and 0 <= o["lgd_estimada"] <= 1 for o in ops)


def test_p1_pipeline_extremo_a_extremo(spark, tmp_path):
    csv = data_generator.generar_csv(tmp_path / "raw" / "cartera_cib.csv")
    salida = tmp_path / "processed"
    resumen = ejecutar_pipeline(spark, csv, salida)

    # Ficheros: Parquet legible de forma independiente (PyArrow) y JSON idéntico al devuelto.
    grupos_pq = pq.read_table(salida / NOMBRE_GRUPOS_PARQUET)
    sectores_pq = pq.read_table(salida / NOMBRE_SECTORES_PARQUET)
    assert grupos_pq.num_rows == resumen["kpis"]["num_grupos"]
    assert sectores_pq.num_rows == len(resumen["sectores"])
    assert {"exposicion_neta", "peso_cartera", "alerta_concentracion", "alerta_rating_critico"} <= set(grupos_pq.column_names)
    ops_pq = pq.read_table(salida / NOMBRE_OPERACIONES_PARQUET)
    assert ops_pq.num_rows == 500
    assert {"id_operacion", "exposicion_neta", "perdida_esperada", "es_especulativo"} <= set(ops_pq.column_names)
    assert min(ops_pq.column("exposicion_neta").to_pylist()) == 0.0  # hay sobrecolateralizadas, ninguna < 0
    assert sum(ops_pq.column("perdida_esperada").to_pylist()) == pytest.approx(resumen["kpis"]["perdida_esperada_total"])
    assert json.loads((salida / NOMBRE_RESUMEN_JSON).read_text(encoding="utf-8")) == resumen

    # Coherencia de KPIs con las agregaciones.
    k = resumen["kpis"]
    assert k["num_operaciones"] == 500
    assert sum(g["exposicion_neta"] for g in resumen["grupos"]) == pytest.approx(k["exposicion_neta_total"])
    assert sum(s["exposicion_neta"] for s in resumen["sectores"]) == pytest.approx(k["exposicion_neta_total"])
    assert sum(g["perdida_esperada"] for g in resumen["grupos"]) == pytest.approx(k["perdida_esperada_total"])
    assert 0 < k["exposicion_neta_total"] < k["exposicion_bruta_total"]

    # Ranking ordenado y casos de gobernanza visibles en el dashboard.
    eads = [g["exposicion_neta"] for g in resumen["grupos"]]
    assert eads == sorted(eads, reverse=True)
    assert k["grupos_alerta_concentracion"] >= 2
    assert k["grupos_alerta_rating_critico"] >= 2
    por_nombre = {g["grupo_empresarial"]: g for g in resumen["grupos"]}
    assert set(por_nombre["Grupo Aldebarán"]["alertas"]) == {"CONCENTRACION_ALTA", "RATING_CRITICO"}
    assert "CONCENTRACION_ALTA" in por_nombre["Grupo Orión"]["alertas"]
    assert por_nombre["Grupo Hydra"]["alertas"] == ["RATING_CRITICO"]


# --- 5. Endpoints FastAPI --------------------------------------------------------------------

@pytest.fixture(scope="module")
def cliente(spark, tmp_path_factory):
    """Cliente con datos en un directorio temporal; el arranque genera y procesa la cartera."""
    directorio = tmp_path_factory.mktemp("datos_api")
    parche = pytest.MonkeyPatch()
    parche.setenv("CREDIT_EXPOSURE_DATA_DIR", str(directorio))
    parche.setattr(dashboard, "_spark", spark)          # reutiliza la sesión de test
    parche.setattr(dashboard, "_spark_es_propia", False)  # y el dashboard no la detiene
    parche.setattr(dashboard, "_operaciones_cache", None)
    with TestClient(dashboard.app) as c:
        yield c
    parche.undo()


def test_a1_health(cliente):
    r = cliente.get("/health")
    assert r.status_code == 200
    cuerpo = r.json()
    assert cuerpo["status"] == "ok"
    assert cuerpo["servicio"] == "pyspark-credit-exposure"
    assert cuerpo["spark_version"] == "3.5.3"
    assert cuerpo["datos_disponibles"] is True


def test_a2_riesgo_cartera(cliente):
    r = cliente.get("/api/v1/riesgo-cartera")
    assert r.status_code == 200
    cuerpo = r.json()
    assert {"kpis", "grupos", "sectores", "umbrales"} <= cuerpo.keys()
    assert cuerpo["kpis"]["num_operaciones"] == 500
    assert cuerpo["kpis"]["grupos_en_alerta"] >= 2
    assert cuerpo["umbrales"]["ratings_especulativos"] == ["BB-", "B+", "B", "CCC"]


def test_a3_recalcular(cliente):
    r = cliente.post("/api/v1/recalcular")
    assert r.status_code == 200
    cuerpo = r.json()
    assert cuerpo["estado"] == "ok"
    assert cuerpo["duracion_segundos"] >= 0
    assert cuerpo["resumen"]["kpis"] == cliente.get("/api/v1/riesgo-cartera").json()["kpis"]


def test_a4_dashboard_html(cliente):
    r = cliente.get("/")
    assert r.status_code == 200
    assert "text/html" in r.headers["content-type"]
    assert "Ejecutar Pipeline PySpark" in r.text


def test_a5_operaciones_paginacion(cliente):
    r = cliente.get("/api/v1/operaciones")  # valores por defecto: page=1, page_size=20
    assert r.status_code == 200
    p1 = r.json()
    assert (p1["total"], p1["page"], p1["page_size"], p1["total_pages"]) == (500, 1, 20, 25)
    assert len(p1["items"]) == 20
    assert p1["items"][0]["id_operacion"] == "OP-2026-00001"
    assert {"id_operacion", "contraparte", "grupo_empresarial", "sector", "importe_bruto_euros",
            "garantia_euros", "exposicion_neta", "rating_crediticio", "perdida_esperada",
            "es_especulativo"} <= p1["items"][0].keys()

    # Páginas consecutivas sin solapes y que, juntas, cubren las 500 operaciones.
    ids = []
    for pagina in range(1, 11):
        datos = cliente.get("/api/v1/operaciones", params={"page": pagina, "page_size": 50}).json()
        assert datos["total_pages"] == 10
        ids += [o["id_operacion"] for o in datos["items"]]
    assert len(ids) == len(set(ids)) == 500
    assert ids == sorted(ids)

    # Última página parcial: 500 / 30 → 17 páginas, la última con 20 operaciones.
    ultima = cliente.get("/api/v1/operaciones", params={"page": 17, "page_size": 30}).json()
    assert ultima["total_pages"] == 17
    assert len(ultima["items"]) == 20

    # Más allá de la última página: lista vacía, sin error.
    fuera = cliente.get("/api/v1/operaciones", params={"page": 99, "page_size": 20}).json()
    assert fuera["items"] == [] and fuera["total"] == 500


def test_a6_operaciones_filtros(cliente):
    resumen = cliente.get("/api/v1/riesgo-cartera").json()
    orion = next(g for g in resumen["grupos"] if g["grupo_empresarial"] == "Grupo Orión")

    por_grupo = cliente.get("/api/v1/operaciones", params={"grupo": "Grupo Orión", "page_size": 100}).json()
    assert por_grupo["total"] == orion["num_operaciones"]
    assert por_grupo["total_pages"] == 1
    assert all(o["grupo_empresarial"] == "Grupo Orión" for o in por_grupo["items"])
    assert sum(o["exposicion_neta"] for o in por_grupo["items"]) == pytest.approx(orion["exposicion_neta"])

    # El filtro de grupo es exacto: un nombre parcial no devuelve nada.
    parcial = cliente.get("/api/v1/operaciones", params={"grupo": "Orión"}).json()
    assert (parcial["total"], parcial["total_pages"], parcial["items"]) == (0, 0, [])

    # La búsqueda ignora mayúsculas y tildes, y busca en contraparte, grupo e ID.
    busqueda = cliente.get("/api/v1/operaciones", params={"search": "ORION", "page_size": 100}).json()
    assert busqueda["total"] == orion["num_operaciones"]
    por_id = cliente.get("/api/v1/operaciones", params={"search": "op-2026-00042"}).json()
    assert [o["id_operacion"] for o in por_id["items"]] == ["OP-2026-00042"]

    # Filtros combinados (AND): búsqueda de otro grupo dentro de Orión → vacío.
    combinados = cliente.get("/api/v1/operaciones", params={"grupo": "Grupo Orión", "search": "Hydra"}).json()
    assert combinados["total"] == 0


@pytest.mark.parametrize("params", [{"page": 0}, {"page_size": 0}, {"page_size": 1001}, {"page": "abc"},
                                    {"offset": -1}, {"offset": "x"}])
def test_a7_operaciones_validacion(cliente, params):
    assert cliente.get("/api/v1/operaciones", params=params).status_code == 422


def test_a8_operaciones_totales_filtrados(cliente):
    campos = ("importe_bruto_euros", "garantia_euros", "exposicion_neta", "perdida_esperada")
    kpis = cliente.get("/api/v1/riesgo-cartera").json()["kpis"]

    # Sin filtro: los totales cubren las 500 operaciones aunque la página solo traiga 10.
    sin_filtro = cliente.get("/api/v1/operaciones", params={"page_size": 10}).json()
    t = sin_filtro["totales_filtrados"]
    assert set(t) == set(campos)
    assert len(sin_filtro["items"]) == 10
    assert t["importe_bruto_euros"] == pytest.approx(kpis["exposicion_bruta_total"], abs=0.01)
    assert t["garantia_euros"] == pytest.approx(kpis["garantias_total"], abs=0.01)
    assert t["exposicion_neta"] == pytest.approx(kpis["exposicion_neta_total"], abs=0.01)
    assert t["perdida_esperada"] == pytest.approx(kpis["perdida_esperada_total"], abs=0.01)
    assert t["importe_bruto_euros"] > sum(o["importe_bruto_euros"] for o in sin_filtro["items"])

    # Con filtro: suma de todas las operaciones del grupo, sea cual sea la página pedida.
    todas = cliente.get("/api/v1/operaciones", params={"grupo": "Grupo Markab", "page_size": 100}).json()
    assert todas["total"] > 5
    esperado = {c: round(sum(o[c] for o in todas["items"]), 2) for c in campos}
    for pagina in (1, 2, 99):
        r = cliente.get("/api/v1/operaciones", params={"grupo": "Grupo Markab", "page": pagina, "page_size": 5}).json()
        for c in campos:
            assert r["totales_filtrados"][c] == pytest.approx(esperado[c], abs=0.01)

    # Sin resultados: totales a cero.
    vacio = cliente.get("/api/v1/operaciones", params={"search": "no-existe-ninguna"}).json()
    assert vacio["totales_filtrados"] == {c: 0.0 for c in campos}


def test_a9_operaciones_offset(cliente):
    # Rango arbitrario 45-70 (no cae en límite de página): offset 44, 26 filas.
    r = cliente.get("/api/v1/operaciones", params={"offset": 44, "page_size": 26}).json()
    assert r["offset"] == 44
    assert [o["id_operacion"] for o in r["items"]] == [f"OP-2026-{i:05d}" for i in range(45, 71)]
    assert r["page"] == 44 // 26 + 1
    assert r["total"] == 500

    # `offset` manda sobre `page`; sin `offset`, la respuesta informa del offset de la página.
    assert cliente.get("/api/v1/operaciones", params={"offset": 10, "page": 7, "page_size": 5}).json()["items"][0]["id_operacion"] == "OP-2026-00011"
    assert cliente.get("/api/v1/operaciones", params={"page": 3, "page_size": 20}).json()["offset"] == 40

    # Rango 1-500: toda la cartera en una sola respuesta (page_size admite hasta 1000).
    todo = cliente.get("/api/v1/operaciones", params={"offset": 0, "page_size": 1000}).json()
    assert len(todo["items"]) == 500 and todo["total_pages"] == 1

    # Offset más allá del final: lista vacía, totales intactos.
    fuera = cliente.get("/api/v1/operaciones", params={"offset": 500}).json()
    assert fuera["items"] == [] and fuera["total"] == 500
    assert fuera["totales_filtrados"] == todo["totales_filtrados"]


def test_a10_logomarca_y_favicon(cliente):
    for ruta in ("/favicon.ico", "/favicon.png"):
        r = cliente.get(ruta)
        assert r.status_code == 200
        assert r.headers["content-type"] == "image/png"
        assert r.content[:8] == b"\x89PNG\r\n\x1a\n"

    svg = cliente.get("/favicon.svg")
    assert svg.status_code == 200
    assert svg.headers["content-type"].startswith("image/svg+xml")
    assert "<svg" in svg.text

    for logo in ("logo.svg", "logo-oscuro.svg", "icono.svg"):
        r = cliente.get(f"/static/img/{logo}")
        assert r.status_code == 200 and "<svg" in r.text
    assert "PySpark Credit Exposure" in cliente.get("/static/img/logo.svg").text

    html = cliente.get("/").text
    assert 'href="/favicon.svg"' in html and 'href="/favicon.png"' in html
    for docs in ("/docs", "/redoc"):
        r = cliente.get(docs)
        assert r.status_code == 200
        assert "/favicon.png" in r.text
