import json
import sys
import urllib.error
import urllib.request

KIBANA = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:5601"

INDICES = [
    "t3_q1_equipos",
    "t3_q2_goles",
    "t3_q3_rendimiento_global",
    "t3_q3_rendimiento_temporada",
    "t3_q4_distribucion",
    "t3_q5_promedio_goles",
    "t3_q6_partidos_temporada",
    "t3_q6_partidos_mes",
    "t3_q7_rendimiento_ofensivo",
    "t3_q8_partidos_mas_goles",
]


def crear(indice):
    cuerpo = {"data_view": {"id": indice, "title": indice, "name": indice}, "override": True}
    req = urllib.request.Request(
        f"{KIBANA}/api/data_views/data_view", method="POST",
        data=json.dumps(cuerpo).encode("utf-8"),
        headers={"Content-Type": "application/json", "kbn-xsrf": "true"})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return f"{e.code} {e.read().decode('utf-8', 'replace')[:200]}"


for i in INDICES:
    print(f"{i}: {crear(i)}")
