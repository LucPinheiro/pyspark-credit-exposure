---
description: Aplica un cambio de comportamiento siguiendo la metodología Spec-First (SPEC → código → tests en Docker → README)
argument-hint: <descripción del cambio>
---

Aplica este cambio siguiendo la metodología Spec-First del proyecto: $ARGUMENTS

Sigue estos pasos en orden y no pases al siguiente sin terminar el anterior:

1. **Análisis.** Lee las secciones de `SPEC.md` afectadas y el código relacionado
   (`src/spark_pipeline.py`, `src/dashboard.py`, `src/static/index.html`). Si el cambio toca las
   fórmulas de Basilea (§1), las reglas de gobernanza (§2) o el esquema de entrada (§3.1), explica
   primero qué invariante de `CLAUDE.md` afecta y cómo se mantiene. Si el cambio rebajaría una
   alerta (subir un umbral, quitar un rating especulativo, permitir EAD negativa), detente y
   pregunta antes de seguir.

2. **SPEC.** Actualiza `SPEC.md`:
   - la sección correspondiente, con el comportamiento nuevo y sus casos borde y de error;
   - una fila nueva en el **historial de cambios** y la **versión de la spec**;
   - las filas de la tabla de trazabilidad de §6 para los tests que vas a escribir.

3. **Implementación.** Cambia `src/` con el mínimo código necesario. Los cálculos de negocio van en
   Spark (DataFrames / Spark SQL) o en la API, nunca en el JavaScript del dashboard. Si cambia la
   API, sube `__version__` en `src/__init__.py` y los ejemplos de `/health` en SPEC y README.

4. **Tests.** Escribe los tests indicados en la trazabilidad (ver convenciones en `CLAUDE.md`).
   Incluye al menos un caso que falle sin el cambio y, si hay umbrales, el valor exacto del umbral.

5. **Verificación en Docker.** Ejecuta:
   - `docker compose up -d --build`
   - `docker compose exec spark-dashboard pytest -v`
   - `curl http://localhost:8001/health`

   Si algo falla, corrige el código o el dato de prueba; nunca relajes una regla de gobernanza.
   No ejecutes `pytest` en Windows local (Spark necesita JVM).

6. **Documentación.** Actualiza `README.md` si cambia el uso (endpoints, parámetros, comandos). Si
   cambia la interfaz de forma visible, regenera las capturas con `scripts/capturar_pantallas.py`.

Termina con un resumen: qué cambió en la SPEC (versión), qué archivos tocaste, cuántos tests pasan
y cualquier riesgo o decisión que deba revisar una persona.
