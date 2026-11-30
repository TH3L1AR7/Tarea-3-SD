"""Importa los dashboards de la Tarea 3 en Kibana usando solo la API (sin la UI).

Pasos:
  1. Espera a que Kibana responda (GET /api/status).
  2. Activa el ajuste avanzado courier:ignoreFilterIfFieldNotInIndex, que no
     viaja en los exports .ndjson. Sin él, un filtro por un campo que no existe
     en un índice (p. ej. `temporada` en Q1) deja en blanco ese panel.
  3. Importa cada kibana/*.ndjson con overwrite=true. Los exports incluyen sus
     objetos relacionados (data views, búsquedas, visualizaciones), así que la
     importación es idempotente: repetirla sobrescribe los mismos IDs.

Uso (desde la raíz del repo):
    python scripts/importar_kibana.py
    python scripts/importar_kibana.py --kibana http://localhost:5601

Solo usa la biblioteca estándar de Python.
"""
import argparse
import glob
import json
import os
import sys
import time
import urllib.error
import urllib.request
import uuid

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
AJUSTES = {"courier:ignoreFilterIfFieldNotInIndex": True}


def pedir(url, metodo="GET", cuerpo=None, cabeceras=None, timeout=30):
    req = urllib.request.Request(url, data=cuerpo, method=metodo)
    req.add_header("kbn-xsrf", "true")
    for k, v in (cabeceras or {}).items():
        req.add_header(k, v)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.status, json.loads(r.read().decode("utf-8") or "{}")


def esperar_kibana(base, intentos=40, pausa=5):
    for i in range(1, intentos + 1):
        try:
            _, st = pedir(f"{base}/api/status")
            nivel = st.get("status", {}).get("overall", {}).get("level")
            if nivel == "available":
                print(f"[ok] Kibana disponible ({base})")
                return
            print(f"[..] Kibana responde pero está '{nivel}' ({i}/{intentos})")
        except (urllib.error.URLError, ConnectionError, TimeoutError, json.JSONDecodeError):
            print(f"[..] Esperando a Kibana ({i}/{intentos})")
        time.sleep(pausa)
    sys.exit("[error] Kibana no respondió. ¿Está corriendo `docker compose up -d`?")


def aplicar_ajustes(base):
    cuerpo = json.dumps({"changes": AJUSTES}).encode("utf-8")
    pedir(f"{base}/api/kibana/settings", "POST", cuerpo, {"Content-Type": "application/json"})
    for k, v in AJUSTES.items():
        print(f"[ok] Ajuste avanzado {k} = {v}")


def importar(base, ruta):
    limite = uuid.uuid4().hex
    with open(ruta, "rb") as f:
        contenido = f.read()
    cuerpo = (
        f"--{limite}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="{os.path.basename(ruta)}"\r\n'
        "Content-Type: application/ndjson\r\n\r\n"
    ).encode("utf-8") + contenido + f"\r\n--{limite}--\r\n".encode("utf-8")
    _, res = pedir(
        f"{base}/api/saved_objects/_import?overwrite=true",
        "POST",
        cuerpo,
        {"Content-Type": f"multipart/form-data; boundary={limite}"},
        timeout=120,
    )
    nombre = os.path.basename(ruta)
    if res.get("success"):
        print(f"[ok] {nombre}: {res.get('successCount', 0)} objetos importados")
        return True
    print(f"[error] {nombre}: importación con errores")
    for e in res.get("errors", []):
        print(f"        - {e.get('type')} {e.get('id')}: {e.get('error', {}).get('type')}")
    return False


def verificar(base):
    """Confirma que los dashboards, búsquedas y data views quedaron en Kibana."""
    _, r = pedir(f"{base}/api/saved_objects/_find?type=dashboard&per_page=100")
    titulos = sorted(o["attributes"]["title"] for o in r.get("saved_objects", []))
    for t in titulos:
        print(f"[ok] Dashboard en Kibana: {t}")
    _, r = pedir(f"{base}/api/saved_objects/_find?type=index-pattern&per_page=1000")
    n_dv = sum(o["attributes"]["title"].startswith("t3_") for o in r.get("saved_objects", []))
    print(f"[ok] Data views t3_*: {n_dv}")
    _, r = pedir(f"{base}/api/kibana/settings")
    valor = r.get("settings", {}).get("courier:ignoreFilterIfFieldNotInIndex", {}).get("userValue")
    print(f"[{'ok' if valor else 'error'}] courier:ignoreFilterIfFieldNotInIndex = {valor}")
    return len(titulos) >= 2 and n_dv >= 10 and bool(valor)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--kibana", default=os.environ.get("KIBANA_URL", "http://localhost:5601"))
    p.add_argument("--carpeta", default=os.path.join(RAIZ, "kibana"))
    a = p.parse_args()
    base = a.kibana.rstrip("/")

    archivos = sorted(glob.glob(os.path.join(a.carpeta, "*.ndjson")))
    if not archivos:
        sys.exit(f"[error] No hay .ndjson en {a.carpeta}")

    esperar_kibana(base)
    aplicar_ajustes(base)
    ok = all([importar(base, r) for r in archivos])
    ok &= verificar(base)
    print(f"\nListo. Abre {base}/app/dashboards" if ok else "\nHubo errores en la importación.")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
