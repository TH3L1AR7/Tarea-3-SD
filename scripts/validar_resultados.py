"""Valida que lo indexado en Elasticsearch sea idéntico a la salida de las 8 consultas de Spark.

Para cada uno de los 10 índices `t3_*` comprueba:
  1. Conteo:   documentos en Elasticsearch == filas que entrega Spark.
  2. IDs:      cada `_id` es la clave esperada (equipo, equipo|temporada, mes, match_id...),
               sin faltantes, sin sobrantes y sin duplicados.
  3. Campos:   cada documento tiene todos los campos esperados.
  4. Valores:  cada valor coincide con el de Spark (enteros y textos exactos; decimales
               con tolerancia 1e-9). Para Q7 y Q8 también se compara el `ranking`.
  5. Mapeo:    el tipo de cada campo en Elasticsearch es el definido (keyword/integer/double).

Fuente de Spark (la referencia):
  - por defecto ejecuta las 8 consultas en vivo con POST /analyze?persist=false;
  - con --referencia ARCHIVO usa una salida de /analyze guardada antes (p. ej. referencia_spark.json).

Carga repetida: con --cargas N ejecuta N veces POST /index antes de validar y comprueba que
los conteos no cambian entre ejecuciones (sin duplicados ni inconsistencias).

Ejemplos (desde la raíz del repo, con `docker compose up -d` corriendo):
    python scripts/validar_resultados.py
    python scripts/validar_resultados.py --referencia referencia_spark.json
    python scripts/validar_resultados.py --cargas 3 --modo upsert
    python scripts/validar_resultados.py --salida validacion/informe.txt

Solo usa la biblioteca estándar de Python. Código de salida 0 si todo coincide, 1 si no.
"""
import argparse
import json
import math
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

KW, INT, DBL = "keyword", "integer", "double"


# --------------------------------------------------------------------------------------
# Qué debería haber en cada índice, construido de forma independiente al indexador a
# partir de la salida de Spark (`resultados` de /analyze).
# --------------------------------------------------------------------------------------
def _q4(r):
    return [{"tipo": k, "cantidad": v["cantidad"], "porcentaje": v["porcentaje"]} for k, v in r.items()]


def _q6_mes(r):
    return [{**x, "anio": x["mes"][:4]} for x in r["por_mes"]]


def _ranking(filas):
    return [{"ranking": i + 1, **x} for i, x in enumerate(filas)]


ESPEC = [
    {"q": "Q1", "indice": "t3_q1_equipos", "consulta": "q1_estadisticas_por_equipo",
     "filas": lambda r: r, "id": lambda x: x["equipo"],
     "campos": {"equipo": KW, "PJ": INT, "V": INT, "E": INT, "D": INT}},
    {"q": "Q2", "indice": "t3_q2_goles", "consulta": "q2_goles_por_equipo",
     "filas": lambda r: r, "id": lambda x: x["equipo"],
     "campos": {"equipo": KW, "GF": INT, "GC": INT, "DG": INT}},
    {"q": "Q3", "indice": "t3_q3_rendimiento_global", "consulta": "q3_puntos_rendimiento",
     "filas": lambda r: r["global"], "id": lambda x: x["equipo"],
     "campos": {"equipo": KW, "PJ": INT, "PTS": INT, "pct_victorias": DBL, "prom_puntos_partido": DBL}},
    {"q": "Q3", "indice": "t3_q3_rendimiento_temporada", "consulta": "q3_puntos_rendimiento",
     "filas": lambda r: r["por_temporada"], "id": lambda x: f"{x['equipo']}|{x['temporada']}",
     "campos": {"equipo": KW, "temporada": KW, "PJ": INT, "PTS": INT,
                "pct_victorias": DBL, "prom_puntos_partido": DBL}},
    {"q": "Q4", "indice": "t3_q4_distribucion", "consulta": "q4_distribucion_resultados",
     "filas": _q4, "id": lambda x: x["tipo"],
     "campos": {"tipo": KW, "cantidad": INT, "porcentaje": DBL}},
    {"q": "Q5", "indice": "t3_q5_promedio_goles", "consulta": "q5_promedio_goles",
     "filas": lambda r: [r], "id": lambda x: "global",
     "campos": {"partidos": INT, "goles_totales": INT, "promedio_goles_partido": DBL}},
    {"q": "Q6", "indice": "t3_q6_partidos_temporada", "consulta": "q6_partidos_por_periodo",
     "filas": lambda r: r["por_temporada"], "id": lambda x: x["temporada"],
     "campos": {"temporada": KW, "partidos": INT}},
    {"q": "Q6", "indice": "t3_q6_partidos_mes", "consulta": "q6_partidos_por_periodo",
     "filas": _q6_mes, "id": lambda x: x["mes"],
     "campos": {"mes": KW, "anio": KW, "partidos": INT}},
    {"q": "Q7", "indice": "t3_q7_rendimiento_ofensivo", "consulta": "q7_rendimiento_ofensivo",
     "filas": _ranking, "id": lambda x: x["equipo"],
     "campos": {"ranking": INT, "equipo": KW, "GF": INT, "PJ": INT, "GF_por_partido": DBL}},
    {"q": "Q8", "indice": "t3_q8_partidos_mas_goles", "consulta": "q8_partidos_mas_goles",
     "filas": _ranking, "id": lambda x: x["match_id"],
     "campos": {"ranking": INT, "match_id": KW, "partido": KW, "fecha": KW, "temporada": KW,
                "resultado": KW, "goles": INT}},
]


# --------------------------------------------------------------------------------------
# HTTP
# --------------------------------------------------------------------------------------
def http(metodo, url, cuerpo=None, timeout=600):
    datos = None if cuerpo is None else json.dumps(cuerpo).encode("utf-8")
    req = urllib.request.Request(url, data=datos, method=metodo,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read() or b"{}")
        except json.JSONDecodeError:
            return e.code, {}


def salir(msg):
    print(f"[error] {msg}")
    sys.exit(2)


def resultados_spark(args, log):
    if args.referencia:
        with open(args.referencia, encoding="utf-8") as f:
            datos = json.load(f)
        log(f"Referencia Spark: archivo {args.referencia}")
    else:
        log(f"Referencia Spark: POST {args.spark}/analyze?persist=false (8 consultas en vivo)")
        t0 = time.perf_counter()
        try:
            st, datos = http("POST", f"{args.spark}/analyze?persist=false")
        except urllib.error.URLError as e:
            salir(f"No se pudo conectar a Spark en {args.spark}: {e.reason}")
        if st != 200:
            salir(f"/analyze respondió {st}: {datos}")
        log(f"  {datos.get('partidos_analizados')} partidos analizados en "
            f"{time.perf_counter() - t0:.1f} s")
        if args.guardar_referencia:
            with open(args.guardar_referencia, "w", encoding="utf-8") as f:
                json.dump(datos, f, ensure_ascii=False, indent=2)
            log(f"  Salida de Spark guardada en {args.guardar_referencia}")
    return datos["resultados"] if "resultados" in datos else datos


def docs_es(es, indice):
    st, r = http("POST", f"{es}/{indice}/_search",
                 {"size": 10000, "query": {"match_all": {}}, "version": True})
    if st == 404:
        return None
    if st != 200:
        salir(f"Elasticsearch respondió {st} para {indice}: {r}")
    return r["hits"]["hits"]


def mapeo_es(es, indice):
    st, r = http("GET", f"{es}/{indice}/_mapping")
    if st != 200:
        return {}
    props = next(iter(r.values()))["mappings"].get("properties", {})
    return {k: v.get("type") for k, v in props.items()}


def contar(es, indice):
    st, r = http("GET", f"{es}/{indice}/_count")
    return r.get("count") if st == 200 else None


# --------------------------------------------------------------------------------------
# Comparación
# --------------------------------------------------------------------------------------
def iguales(a, b):
    if isinstance(a, bool) or isinstance(b, bool):
        return a == b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return math.isclose(a, b, rel_tol=0, abs_tol=1e-9)
    return a == b


def validar_indice(es, e, resultados):
    esperadas = e["filas"](resultados[e["consulta"]])
    esperado = {}
    for x in esperadas:
        esperado[e["id"](x)] = x
    difs = []
    hits = docs_es(es, e["indice"])
    if hits is None:
        return {"ok": False, "n_es": 0, "n_spark": len(esperadas), "valores": 0,
                "difs": ["el índice no existe (ejecuta POST /index)"]}

    ids_es = [h["_id"] for h in hits]
    if len(ids_es) != len(set(ids_es)):
        difs.append("hay _id duplicados")
    if len(hits) != len(esperadas):
        difs.append(f"conteo: ES={len(hits)} Spark={len(esperadas)}")
    faltan = sorted(set(esperado) - set(ids_es))
    sobran = sorted(set(ids_es) - set(esperado))
    if faltan:
        difs.append(f"faltan en ES: {faltan[:5]}{' ...' if len(faltan) > 5 else ''}")
    if sobran:
        difs.append(f"sobran en ES: {sobran[:5]}{' ...' if len(sobran) > 5 else ''}")

    comparados = 0
    for h in hits:
        ref = esperado.get(h["_id"])
        if ref is None:
            continue
        src = h["_source"]
        if src.get("doc_id") != h["_id"]:
            difs.append(f"[{h['_id']}] doc_id={src.get('doc_id')!r} distinto de _id")
        for campo in e["campos"]:
            comparados += 1
            if campo not in src:
                difs.append(f"[{h['_id']}] falta el campo {campo}")
            elif not iguales(src[campo], ref.get(campo)):
                difs.append(f"[{h['_id']}] {campo}: ES={src[campo]!r} Spark={ref.get(campo)!r}")

    tipos = mapeo_es(es, e["indice"])
    for campo, tipo in {"doc_id": KW, **e["campos"]}.items():
        if tipos.get(campo) != tipo:
            difs.append(f"mapeo de {campo}: ES={tipos.get(campo)} esperado={tipo}")

    versiones = sorted({h.get("_version", 1) for h in hits})
    return {"ok": not difs, "n_es": len(hits), "n_spark": len(esperadas),
            "valores": comparados, "difs": difs, "versiones": versiones}


def _rango(v):
    if not v:
        return "-"
    return str(v[0]) if v[0] == v[-1] else f"{v[0]}-{v[-1]}"


def cargas_repetidas(args, log):
    modo = "true" if args.modo == "recrear" else "false"
    log(f"\nCarga repetida: {args.cargas} x POST /index?recrear={modo}")
    log(f"{'carga':>5}  {'t_indexacion_seg':>16}  conteos por índice")
    conteos_previos, estable = None, True
    for i in range(1, args.cargas + 1):
        try:
            st, r = http("POST", f"{args.spark}/index?recrear={modo}")
        except urllib.error.URLError as e:
            salir(f"No se pudo conectar a Spark en {args.spark}: {e.reason}")
        if st != 200:
            salir(f"/index respondió {st}: {r}")
        conteos = {x["indice"]: contar(args.es, x["indice"]) for x in r["indices"]}
        log(f"{i:>5}  {r['t_indexacion_seg']:>16}  {sum(conteos.values())} docs "
            f"({', '.join(str(v) for v in conteos.values())})")
        if conteos_previos is not None and conteos != conteos_previos:
            estable = False
        conteos_previos = conteos
    log("  => conteos idénticos en todas las cargas (sin duplicados)" if estable
        else "  => los conteos CAMBIARON entre cargas")
    return estable


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--es", default=os.environ.get("ES_URL", "http://localhost:9200"))
    p.add_argument("--spark", default=os.environ.get("SPARK_URL", "http://localhost:8002"))
    p.add_argument("--referencia", help="JSON con la salida de /analyze (si no, se ejecuta en vivo)")
    p.add_argument("--guardar-referencia", help="Guarda la salida de /analyze en este archivo")
    p.add_argument("--cargas", type=int, default=0, help="Ejecutar POST /index N veces antes de validar")
    p.add_argument("--modo", choices=["recrear", "upsert"], default="recrear",
                   help="recrear: /index?recrear=true; upsert: /index?recrear=false")
    p.add_argument("--salida", help="Además de imprimir, guarda el informe en este archivo")
    p.add_argument("--max-difs", type=int, default=10, help="Diferencias a mostrar por índice")
    args = p.parse_args()
    args.es, args.spark = args.es.rstrip("/"), args.spark.rstrip("/")
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except AttributeError:
        pass

    lineas = []

    def log(s=""):
        print(s)
        lineas.append(s)

    log("Validación Spark -> Elasticsearch (Tarea 3, Grupo 10)")
    log(f"Fecha: {time.strftime('%Y-%m-%d %H:%M:%S')}  |  Elasticsearch: {args.es}")

    estable = cargas_repetidas(args, log) if args.cargas > 0 else True
    resultados = resultados_spark(args, log)

    log("")
    log(f"{'Q':<3} {'índice':<30} {'docs ES':>7} {'Spark':>6} {'valores':>8} {'_version':>8}  resultado")
    log("-" * 81)
    total_ok, total_valores, detalle = True, 0, []
    for e in ESPEC:
        r = validar_indice(args.es, e, resultados)
        total_ok &= r["ok"]
        total_valores += r["valores"]
        log(f"{e['q']:<3} {e['indice']:<30} {r['n_es']:>7} {r['n_spark']:>6} {r['valores']:>8} "
            f"{_rango(r.get('versiones')):>8}  {'OK' if r['ok'] else 'DIF'}")
        if r["difs"]:
            detalle.append((e["indice"], r["difs"]))
    log("-" * 81)

    for indice, difs in detalle:
        log(f"\nDiferencias en {indice}:")
        for d in difs[:args.max_difs]:
            log(f"  - {d}")
        if len(difs) > args.max_difs:
            log(f"  ... y {len(difs) - args.max_difs} más")

    todo_ok = total_ok and estable
    log("_version: con recrear=true siempre es 1 (índice nuevo); con recrear=false sube en cada")
    log("carga porque el mismo _id se sobrescribe en lugar de crear un documento nuevo.")
    log(f"\n{total_valores} valores comparados en 10 índices (8 consultas).")
    log("RESULTADO: OK, Elasticsearch coincide con Spark." if todo_ok
        else "RESULTADO: DIF, hay diferencias (ver detalle).")

    if args.salida:
        os.makedirs(os.path.dirname(os.path.abspath(args.salida)), exist_ok=True)
        with open(args.salida, "w", encoding="utf-8", newline="\n") as f:
            f.write("\n".join(lineas) + "\n")
        print(f"Informe guardado en {args.salida}")
    sys.exit(0 if todo_ok else 1)


if __name__ == "__main__":
    main()
