# Evidencia de ejecución

Salidas reales obtenidas con el stack levantado (`docker compose up -d`).

| Archivo | Cómo se generó |
|---|---|
| `indexacion.json` | `curl -s -X POST localhost:8002/index > evidencia/indexacion.json` |
| `indexacion_upsert.json` | `curl -s -X POST "localhost:8002/index?recrear=false" > evidencia/indexacion_upsert.json` |
| `validacion.txt` | `python scripts/validar_resultados.py --cargas 3 --salida evidencia/validacion.txt` |
| `validacion_upsert.txt` | `python scripts/validar_resultados.py --cargas 3 --modo upsert --salida evidencia/validacion_upsert.txt` |
