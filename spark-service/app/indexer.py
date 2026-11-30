import json
import os
import time
import urllib.error
import urllib.request

ES_HOST = os.getenv("ES_HOST", "elasticsearch")
ES_PORT = os.getenv("ES_PORT", "9200")
ES_URL = f"http://{ES_HOST}:{ES_PORT}"


def _kw():
    return {"type": "keyword"}


def _int():
    return {"type": "integer"}


def _dbl():
    return {"type": "double"}


def _filas_q1(r):
    return [{"doc_id": x["equipo"], **x} for x in r]


def _filas_q2(r):
    return [{"doc_id": x["equipo"], **x} for x in r]


def _filas_q3_global(r):
    return [{"doc_id": x["equipo"], **x} for x in r["global"]]


def _filas_q3_temporada(r):
    return [{"doc_id": f"{x['equipo']}|{x['temporada']}", **x} for x in r["por_temporada"]]


def _filas_q4(r):
    return [{"doc_id": k, "tipo": k, "cantidad": v["cantidad"], "porcentaje": v["porcentaje"]}
            for k, v in r.items()]


def _filas_q5(r):
    return [{"doc_id": "global", **r}]


def _filas_q6_temporada(r):
    return [{"doc_id": x["temporada"], **x} for x in r["por_temporada"]]


def _filas_q6_mes(r):
    # `anio` es el año calendario del mes (dimensión derivada, no una consulta nueva).
    # No equivale a la temporada: la temporada 2020 se jugó en parte durante 2021.
    return [{"doc_id": x["mes"], "anio": x["mes"][:4], **x} for x in r["por_mes"]]


def _filas_q7(r):
    return [{"doc_id": x["equipo"], "ranking": i + 1, **x} for i, x in enumerate(r)]


def _filas_q8(r):
    return [{"doc_id": x["match_id"], "ranking": i + 1, **x} for i, x in enumerate(r)]


INDICES = [
    {"clave": "q1", "indice": "t3_q1_equipos", "consulta": "q1_estadisticas_por_equipo",
     "filas": _filas_q1,
     "mapeo": {"doc_id": _kw(), "equipo": _kw(), "PJ": _int(), "V": _int(), "E": _int(), "D": _int()}},
    {"clave": "q2", "indice": "t3_q2_goles", "consulta": "q2_goles_por_equipo",
     "filas": _filas_q2,
     "mapeo": {"doc_id": _kw(), "equipo": _kw(), "GF": _int(), "GC": _int(), "DG": _int()}},
    {"clave": "q3", "indice": "t3_q3_rendimiento_global", "consulta": "q3_puntos_rendimiento",
     "filas": _filas_q3_global,
     "mapeo": {"doc_id": _kw(), "equipo": _kw(), "PJ": _int(), "PTS": _int(),
               "pct_victorias": _dbl(), "prom_puntos_partido": _dbl()}},
    {"clave": "q3", "indice": "t3_q3_rendimiento_temporada", "consulta": "q3_puntos_rendimiento",
     "filas": _filas_q3_temporada,
     "mapeo": {"doc_id": _kw(), "equipo": _kw(), "temporada": _kw(), "PJ": _int(), "PTS": _int(),
               "pct_victorias": _dbl(), "prom_puntos_partido": _dbl()}},
    {"clave": "q4", "indice": "t3_q4_distribucion", "consulta": "q4_distribucion_resultados",
     "filas": _filas_q4,
     "mapeo": {"doc_id": _kw(), "tipo": _kw(), "cantidad": _int(), "porcentaje": _dbl()}},
    {"clave": "q5", "indice": "t3_q5_promedio_goles", "consulta": "q5_promedio_goles",
     "filas": _filas_q5,
     "mapeo": {"doc_id": _kw(), "partidos": _int(), "goles_totales": _int(),
               "promedio_goles_partido": _dbl()}},
    {"clave": "q6", "indice": "t3_q6_partidos_temporada", "consulta": "q6_partidos_por_periodo",
     "filas": _filas_q6_temporada,
     "mapeo": {"doc_id": _kw(), "temporada": _kw(), "partidos": _int()}},
    {"clave": "q6", "indice": "t3_q6_partidos_mes", "consulta": "q6_partidos_por_periodo",
     "filas": _filas_q6_mes,
     "mapeo": {"doc_id": _kw(), "mes": _kw(), "anio": _kw(), "partidos": _int()}},
    {"clave": "q7", "indice": "t3_q7_rendimiento_ofensivo", "consulta": "q7_rendimiento_ofensivo",
     "filas": _filas_q7,
     "mapeo": {"doc_id": _kw(), "ranking": _int(), "equipo": _kw(), "GF": _int(), "PJ": _int(),
               "GF_por_partido": _dbl()}},
    {"clave": "q8", "indice": "t3_q8_partidos_mas_goles", "consulta": "q8_partidos_mas_goles",
     "filas": _filas_q8,
     "mapeo": {"doc_id": _kw(), "ranking": _int(), "match_id": _kw(), "partido": _kw(),
               "fecha": _kw(), "temporada": _kw(),
               "resultado": _kw(), "goles": _int()}},
]


def _es(metodo, ruta, cuerpo=None):
    req = urllib.request.Request(
        f"{ES_URL}{ruta}", method=metodo,
        data=None if cuerpo is None else json.dumps(cuerpo).encode("utf-8"),
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        if e.code == 404 and metodo in ("DELETE", "HEAD"):
            return None
        raise RuntimeError(f"{metodo} {ruta} -> {e.code}: {e.read().decode('utf-8', 'replace')}")


def _crear(indice, mapeo):
    _es("PUT", f"/{indice}", {
        "settings": {"number_of_shards": 1, "number_of_replicas": 0},
        "mappings": {"properties": mapeo},
    })


def _recrear(indice, mapeo):
    _es("DELETE", f"/{indice}")
    _crear(indice, mapeo)


def _contar(indice):
    return _es("GET", f"/{indice}/_count")["count"]


def cargar(spark, resultados, solo=None, recrear=True):
    """Indexa los resultados de Spark en Elasticsearch.

    Cada documento usa un `_id` determinista (`doc_id`: equipo, equipo|temporada, mes,
    match_id, ...), así que volver a escribir el mismo resultado sobrescribe el documento
    en vez de duplicarlo.

    - recrear=True (por defecto): borra y vuelve a crear el índice con su mapeo. Cada
      carga deja exactamente el resultado actual de Spark.
    - recrear=False: conserva el índice y hace upsert por `_id`. Los documentos que ya
      existían se sobrescriben (su `_version` sube) y los que ya no están en el resultado
      de Spark se eliminan, de modo que el índice queda igual que con recrear=True.
    """
    t_total = time.perf_counter()
    salida = []
    for e in INDICES:
        if solo and e["clave"] not in solo:
            continue
        filas = e["filas"](resultados[e["consulta"]])
        t0 = time.perf_counter()
        existe = _es("HEAD", f"/{e['indice']}") is not None
        antes = _contar(e["indice"]) if existe else 0
        if recrear or not existe:
            _recrear(e["indice"], e["mapeo"])
        (spark.createDataFrame(filas).write
         .format("org.elasticsearch.spark.sql")
         .option("es.nodes", ES_HOST)
         .option("es.port", ES_PORT)
         .option("es.nodes.wan.only", "true")
         .option("es.mapping.id", "doc_id")
         .option("es.write.operation", "index")
         .mode("append")
         .save(e["indice"]))
        obsoletos = 0
        if not recrear and existe:
            ids = [f["doc_id"] for f in filas]
            r = _es("POST", f"/{e['indice']}/_delete_by_query?refresh=true",
                    {"query": {"bool": {"must_not": {"ids": {"values": ids}}}}})
            obsoletos = r.get("deleted", 0)
        _es("POST", f"/{e['indice']}/_refresh")
        n = _contar(e["indice"])
        salida.append({"indice": e["indice"], "documentos_antes": antes,
                       "documentos_esperados": len(filas), "documentos_en_es": n,
                       "obsoletos_eliminados": obsoletos, "ok": n == len(filas),
                       "t_seg": round(time.perf_counter() - t0, 4)})
    return {"modo": "recrear" if recrear else "upsert_por_id",
            "todos_ok": all(x["ok"] for x in salida),
            "indices": salida, "t_indexacion_seg": round(time.perf_counter() - t_total, 4)}
