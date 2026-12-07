"""Generador de una cartera sintética de operaciones crediticias corporativas (SPEC §3.2).

Todos los nombres son ficticios. Usa solo la librería estándar y una semilla fija para que el
CSV sea idéntico en cada ejecución.
"""

from __future__ import annotations

import csv
import random
from pathlib import Path

SEMILLA = 42
NUM_OPERACIONES = 500
RUTA_CSV_POR_DEFECTO = Path("data") / "raw" / "cartera_cib.csv"

COLUMNAS = [
    "id_operacion",
    "contraparte",
    "grupo_empresarial",
    "sector",
    "pais",
    "importe_bruto_euros",
    "garantia_euros",
    "rating_crediticio",
    "pd_estimada",
    "lgd_estimada",
]

# Escala de rating de mejor a peor y PD base a 12 meses (orientativa).
ESCALA_RATING = ["AAA", "AA", "A", "BBB+", "BBB", "BBB-", "BB+", "BB", "BB-", "B+", "B", "CCC"]
PD_BASE = {
    "AAA": 0.0002, "AA": 0.0004, "A": 0.0008, "BBB+": 0.0015, "BBB": 0.0025, "BBB-": 0.0040,
    "BB+": 0.0070, "BB": 0.0110, "BB-": 0.0180, "B+": 0.0300, "B": 0.0500, "CCC": 0.1800,
}

SECTORES = [
    "Energía", "Infraestructuras", "Telecomunicaciones", "Inmobiliario", "Automoción",
    "Distribución", "Industria química", "Transporte y logística", "Agroalimentario",
    "Tecnología", "Salud", "Turismo",
]
PAISES = ["España", "Portugal", "Francia", "Alemania", "Italia", "México", "Colombia", "Perú",
          "Turquía", "Estados Unidos"]

# Raíces ficticias para los grupos empresariales (nombres de estrellas y constelaciones).
RAICES_GRUPO = [
    "Aldebarán", "Altair", "Andrómeda", "Antares", "Arcturus", "Bellatrix", "Betelgeuse",
    "Canopus", "Capella", "Casiopea", "Centauro", "Deneb", "Draco", "Electra", "Fomalhaut",
    "Hadar", "Hydra", "Izar", "Lyra", "Maia", "Markab", "Mira", "Mizar", "Naos", "Orión",
    "Pegaso", "Perseo", "Polaris", "Procyon", "Régulo", "Rigel", "Sadr", "Shaula", "Sirio",
    "Spica", "Tauro", "Thuban", "Vega", "Zaurak", "Alcor", "Alnair", "Alhena", "Ankaa",
    "Atria", "Avior", "Caph", "Diphda", "Elnath", "Enif", "Gienah", "Hamal", "Kochab",
    "Menkar", "Merak", "Mintaka", "Nunki", "Phecda", "Rasalhague", "Saiph", "Tarazed",
]
SUFIJOS_SOCIEDAD = [
    "Holding S.A.", "Energía S.A.", "Infraestructuras S.L.", "Servicios S.A.",
    "Inversiones S.L.", "Industrial S.A.", "Internacional S.A.", "Logística S.L.",
]

# Casos de gobernanza inyectados de forma determinista (SPEC §3.2):
# grupo -> (sector, rating base, nº operaciones, rango de importe bruto, cobertura de garantía)
CASOS_GOBERNANZA = {
    # CONCENTRACION_ALTA por importe absoluto (> 10 M€) y además RATING_CRITICO.
    "Grupo Aldebarán": ("Energía", "BB-", 6, (4_000_000, 7_000_000), (0.05, 0.20)),
    # CONCENTRACION_ALTA por importe absoluto con grado de inversión.
    "Grupo Orión": ("Infraestructuras", "BBB", 5, (5_000_000, 9_000_000), (0.10, 0.30)),
    # RATING_CRITICO sin concentración: especulativo > 2 M€ pero < 10 M€.
    "Grupo Hydra": ("Turismo", "B", 3, (1_200_000, 1_800_000), (0.00, 0.10)),
}


def _rating_operacion(rng: random.Random, rating_base: str) -> str:
    """Rating de una operación: el del grupo ±1 escalón (las filiales no siempre igualan)."""
    indice = ESCALA_RATING.index(rating_base) + rng.choice([-1, 0, 0, 0, 1])
    return ESCALA_RATING[max(0, min(len(ESCALA_RATING) - 1, indice))]


def _pd(rng: random.Random, rating: str) -> float:
    """PD con ruido acotado (±20 %) sobre la base del rating, en [0, 1]."""
    return round(min(1.0, PD_BASE[rating] * rng.uniform(0.8, 1.2)), 6)


def _lgd(rng: random.Random, cobertura: float) -> float:
    """LGD decreciente con la cobertura de garantía: ~0,65 sin garantía, ~0,20 muy cubierta."""
    base = 0.65 - 0.45 * min(cobertura, 1.0)
    return round(max(0.05, min(0.95, base + rng.uniform(-0.05, 0.05))), 4)


def _construir_grupos(rng: random.Random) -> list[dict]:
    """Define ~60 grupos ficticios con su sector, país, rating base y sociedades."""
    grupos = []
    for raiz in RAICES_GRUPO:
        nombre = f"Grupo {raiz}"
        sociedades = rng.sample(SUFIJOS_SOCIEDAD, k=rng.randint(1, 5))
        grupos.append({
            "nombre": nombre,
            "raiz": raiz,
            "sector": rng.choice(SECTORES),
            "pais": rng.choice(PAISES),
            # Cartera mayoritariamente en grado de inversión, cola especulativa.
            "rating": rng.choices(ESCALA_RATING, weights=[1, 3, 8, 10, 12, 12, 9, 7, 5, 3, 2, 1])[0],
            "sociedades": [f"{raiz} {sufijo}" for sufijo in sociedades],
        })
    return grupos


def generar_operaciones(semilla: int = SEMILLA, num_operaciones: int = NUM_OPERACIONES) -> list[dict]:
    """Devuelve la lista de operaciones sintéticas (deterministas para una semilla dada)."""
    rng = random.Random(semilla)
    grupos = _construir_grupos(rng)
    por_nombre = {g["nombre"]: g for g in grupos}
    operaciones: list[dict] = []

    def nueva_operacion(grupo: dict, rating_base: str, sector: str, rango_importe, rango_cobertura,
                        permitir_sobrecolateral: bool = True) -> dict:
        importe = round(rng.uniform(*rango_importe), 2)
        if permitir_sobrecolateral and rng.random() < 0.05:
            cobertura = rng.uniform(1.0, 1.3)  # caso borde: garantía > importe
        else:
            cobertura = rng.uniform(*rango_cobertura)
        rating = _rating_operacion(rng, rating_base)
        return {
            "contraparte": rng.choice(grupo["sociedades"]),
            "grupo_empresarial": grupo["nombre"],
            "sector": sector,
            "pais": grupo["pais"],
            "importe_bruto_euros": importe,
            "garantia_euros": round(importe * cobertura, 2),
            "rating_crediticio": rating,
            "pd_estimada": _pd(rng, rating),
            "lgd_estimada": _lgd(rng, cobertura),
        }

    # 1) Casos de gobernanza deterministas (rating fijo, sin ruido de escalón ni sobrecolateral).
    for nombre, (sector, rating, n_ops, rango_importe, rango_cob) in CASOS_GOBERNANZA.items():
        grupo = por_nombre[nombre]
        grupo["sector"], grupo["rating"] = sector, rating
        for _ in range(n_ops):
            op = nueva_operacion(grupo, rating, sector, rango_importe, rango_cob, False)
            op["rating_crediticio"] = rating
            op["pd_estimada"] = _pd(rng, rating)
            operaciones.append(op)

    # 2) Resto de la cartera: tickets corporativos medianos repartidos entre los demás grupos.
    resto = [g for g in grupos if g["nombre"] not in CASOS_GOBERNANZA]
    while len(operaciones) < num_operaciones:
        grupo = rng.choice(resto)
        # La mayoría de filiales operan en el sector del grupo; algunas diversifican.
        sector = grupo["sector"] if rng.random() < 0.85 else rng.choice(SECTORES)
        importe_max = rng.choice([900_000, 1_500_000, 2_500_000])
        operaciones.append(
            nueva_operacion(grupo, grupo["rating"], sector, (100_000, importe_max), (0.0, 0.7))
        )

    rng.shuffle(operaciones)
    for i, op in enumerate(operaciones, start=1):
        op["id_operacion"] = f"OP-2026-{i:05d}"
    return operaciones


def generar_csv(ruta: str | Path = RUTA_CSV_POR_DEFECTO, semilla: int = SEMILLA,
                num_operaciones: int = NUM_OPERACIONES) -> Path:
    """Escribe el CSV de la cartera y devuelve su ruta."""
    ruta = Path(ruta)
    ruta.parent.mkdir(parents=True, exist_ok=True)
    with ruta.open("w", newline="", encoding="utf-8") as fichero:
        escritor = csv.DictWriter(fichero, fieldnames=COLUMNAS)
        escritor.writeheader()
        escritor.writerows(generar_operaciones(semilla, num_operaciones))
    return ruta


if __name__ == "__main__":
    destino = generar_csv()
    print(f"Cartera sintética generada: {destino} ({NUM_OPERACIONES} operaciones, seed={SEMILLA})")
