"""Genera las capturas del README con Playwright (herramienta de desarrollo, no de producción).

Requiere el dashboard levantado (`docker compose up -d --build`) y Playwright instalado en un
entorno aparte, no en `requirements.txt`:

    pip install playwright
    python -m playwright install chromium
    python scripts/capturar_pantallas.py            # o: --url http://localhost:8001
"""

from __future__ import annotations

import argparse
from pathlib import Path

from playwright.sync_api import sync_playwright

DIR_SALIDA = Path(__file__).resolve().parent.parent / "docs" / "img"
VIEWPORT = {"width": 1440, "height": 900}


def capturar(url: str) -> None:
    DIR_SALIDA.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        navegador = p.chromium.launch()
        pagina = navegador.new_page(viewport=VIEWPORT, device_scale_factor=1, locale="es-ES")

        # 1) Vista general: KPIs, grupos con alertas, paginador y sectores.
        pagina.goto(url, wait_until="networkidle")
        pagina.wait_for_selector("#tabla-grupos tr[data-grupo]")
        pagina.screenshot(path=DIR_SALIDA / "dashboard-general.png", full_page=True)

        # 2) Clic en «Grupo Orión» → pestaña de operaciones filtrada con la fila de totales.
        pagina.click('#tabla-grupos tr[data-grupo="Grupo Orión"]')
        pagina.wait_for_selector("#pie-totales:not(.hidden)")
        pagina.wait_for_function("document.querySelector('#paginador-ops .pag-total').textContent.trim() === '/ 5'")
        pagina.locator("section[aria-label='Exploración de la cartera']").screenshot(
            path=DIR_SALIDA / "operaciones-filtradas.png"
        )
        navegador.close()
    print(f"Capturas guardadas en {DIR_SALIDA}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--url", default="http://localhost:8001")
    capturar(parser.parse_args().url)
