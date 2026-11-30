# Tarea 3: Visualización Distribuida de Datos (Grupo 10)

Flujo completo: **Soccerway → scraper → collector → MongoDB → Spark (8 consultas de la Tarea 2) → Elasticsearch → Kibana**, desplegado con Docker Compose y sin Logstash.

## Integrantes

| Nombre | Correo |
|---|---|
| Benjamín Casanova | benjamin.casanova@mail.udp.cl |
| Lucas Echeverría | lucas.echeverria@mail.udp.cl |

## Enlaces

- **Video de demostración:** _(agregar enlace)_
- **Documentación de la Tarea 2** (scraper, limpieza, consultas y experimentos): [`docs/README_tarea2.md`](docs/README_tarea2.md)

## Contenido

1. [Arquitectura](#1-arquitectura)
2. [Requisitos y puesta en marcha](#2-requisitos-y-puesta-en-marcha)
3. [Indexación Spark → Elasticsearch](#3-indexación-spark--elasticsearch)
4. [Índices, documentos e IDs](#4-índices-documentos-e-ids)
5. [Cargas repetidas](#5-cargas-repetidas)
6. [Dashboards de Kibana](#6-dashboards-de-kibana)
7. [Validación Spark vs Elasticsearch/Kibana](#7-validación-spark-vs-elasticsearchkibana)
8. [Hallazgos técnicos y limitaciones](#8-hallazgos-técnicos-y-limitaciones)
9. [Estructura del repositorio](#9-estructura-del-repositorio)
10. [Uso de herramientas de IA](#10-uso-de-herramientas-de-ia)

---

## 1. Arquitectura

```mermaid
flowchart LR
    SW[Soccerway] --> SC[scraper-service<br/>:8000]
    SC --> CO[collector-service<br/>:8001]
    CO --> MG[(MongoDB<br/>partidos)]
    MG --> SP[spark-service<br/>:8002<br/>8 consultas RDD]
    SP -->|elasticsearch-spark<br/>es.mapping.id = doc_id| ES[(Elasticsearch<br/>:9200<br/>10 índices t3_*)]
    SP -.->|Tarea 2| MR[(MongoDB<br/>resultados)]
    ES --> KB[Kibana<br/>:5601<br/>2 dashboards]
```

| Servicio | Imagen / build | Puerto | Rol en la Tarea 3 |
|---|---|---|---|
| `mongodb` | `mongo:7` | 27017 | Almacena los partidos crudos (`partidos`). No se modifica. |
| `scraper-service` | `./scraper-service` | 8000 | Scraper de la Tarea 1 y 2 (sin cambios). |
| `collector-service` | `./collector-service` | 8001 | Recolección e ingesta en MongoDB (sin cambios). |
| `spark-service` | `./spark-service` | 8002 | Reutiliza la limpieza y las 8 consultas de la Tarea 2. Agrega el endpoint `POST /index`, que escribe los resultados en Elasticsearch con el conector `elasticsearch-spark-30_2.12:8.15.3`. |
| `elasticsearch` | `elasticsearch:8.15.3` | 9200 | Nodo único (`discovery.type=single-node`), sin seguridad, volumen `es_data`. |
| `kibana` | `kibana:8.15.3` | 5601 | Dashboards sobre los índices `t3_*`. Sus objetos guardados viven en Elasticsearch (volumen `es_data`). |

**Separación de datos.** Los partidos originales quedan en MongoDB (`partidos`). Los resultados analíticos van a índices propios de Elasticsearch (`t3_*`), y la Tarea 2 sigue guardando sus resultados en `resultados`. Ninguna etapa sobrescribe los datos de origen.

**Sin consultas nuevas.** `/index` llama a la misma función `run_pipeline` que `/analyze` (mismas reglas de limpieza R1 a R6 y las mismas 8 funciones de `pipeline.py`). Solo se agregó `spark-service/app/indexer.py`, que convierte cada salida en documentos.

## 2. Requisitos y puesta en marcha

- Docker Desktop (Windows 11, backend WSL2) o Docker Engine con Compose v2. Hay que tener el motor corriendo antes de usar `docker compose`.
- Unos 4 GB de RAM libres para Docker (Elasticsearch usa `-Xms512m -Xmx512m`).
- Python 3.10 o superior en el host, solo para los scripts de `scripts/`. No necesitan `pip install`, porque usan únicamente la biblioteca estándar.

Pasos desde cero (los comandos sirven en `cmd`, PowerShell con `curl.exe`, y bash):

```bash
copy .env.example .env               # bash: cp .env.example .env
docker compose up -d --build
docker compose ps                    # esperar 30 a 60 s a que Elasticsearch y Kibana estén arriba

# Solo si MongoDB está vacío (primera vez): raspar e ingestar (tarda varios minutos)
curl -X POST localhost:8001/collect
curl localhost:8001/count

# Spark: 8 consultas → Elasticsearch
curl -X POST localhost:8002/index

# Kibana: data views, ajuste avanzado y dashboards
python scripts/importar_kibana.py

# Validación Spark vs Elasticsearch
python scripts/validar_resultados.py
```

Luego se abre <http://localhost:5601/app/dashboards>.

| Comando | Efecto sobre los datos |
|---|---|
| `docker compose stop` / `down` | Conserva MongoDB, Elasticsearch y los dashboards. |
| `docker compose down -v` | **Borra los volúmenes**: partidos, índices y dashboards. Después hay que repetir `/collect`, `/index` e `importar_kibana.py`. |

## 3. Indexación Spark → Elasticsearch

```
POST localhost:8002/index                    # las 8 consultas, recrea los índices
POST "localhost:8002/index?only=q3,q7"       # solo algunas consultas
POST "localhost:8002/index?recrear=false"    # upsert por _id sin borrar los índices
```

Pasos de `/index`:

1. Lee MongoDB, crea el RDD, aplica la limpieza y ejecuta las 8 consultas (`run_pipeline`, igual que `/analyze`).
2. Por cada índice, `indexer.py` arma las filas (agrega `doc_id` y, cuando corresponde, `ranking` o `anio`) y crea el índice con un **mapeo explícito**: 1 shard, 0 réplicas, y `keyword`, `integer` o `double` según el campo.
3. Escribe con `DataFrame.write.format("org.elasticsearch.spark.sql")` y las opciones `es.mapping.id=doc_id`, `es.write.operation=index` y `es.nodes.wan.only=true`.
4. Hace `_refresh` y `_count`, y compara los documentos en Elasticsearch con las filas que entregó Spark.

La respuesta incluye los tiempos de carga, que corresponden al aspecto "carga y actualización" de la pauta:

```jsonc
{
  "partidos_analizados": 1052,
  "t_pipeline_seg": "...",            // lectura MongoDB + limpieza + 8 consultas
  "t_consultas_spark_seg": "...",
  "modo": "recrear",
  "todos_ok": true,
  "indices": [
    {"indice": "t3_q1_equipos", "documentos_antes": 29, "documentos_esperados": 29,
     "documentos_en_es": 29, "obsoletos_eliminados": 0, "ok": true, "t_seg": "..."},
    "..."
  ],
  "t_indexacion_seg": "..."           // tiempo total de escritura en Elasticsearch
}
```

La respuesta de una ejecución real está en [`evidencia/indexacion.json`](evidencia/).

## 4. Índices, documentos e IDs

Hay un índice por resultado. Q3 y Q6 entregan dos resultados cada una (global y por temporada; por temporada y por mes), así que son 10 índices para las 8 consultas.

| Q | Índice | Docs | `_id` (`doc_id`) | Campos |
|---|---|---:|---|---|
| 1 | `t3_q1_equipos` | 29 | `equipo` | `equipo` kw, `PJ` `V` `E` `D` int |
| 2 | `t3_q2_goles` | 29 | `equipo` | `equipo` kw, `GF` `GC` `DG` int |
| 3 | `t3_q3_rendimiento_global` | 29 | `equipo` | `equipo` kw, `PJ` `PTS` int, `pct_victorias` `prom_puntos_partido` double |
| 3 | `t3_q3_rendimiento_temporada` | 173 | `equipo\|temporada` | igual que el global + `temporada` kw |
| 4 | `t3_q4_distribucion` | 3 | `victoria_local` / `empate` / `victoria_visitante` | `tipo` kw, `cantidad` int, `porcentaje` double |
| 5 | `t3_q5_promedio_goles` | 1 | `global` | `partidos` `goles_totales` int, `promedio_goles_partido` double |
| 6 | `t3_q6_partidos_temporada` | 10 | `temporada` | `temporada` kw, `partidos` int |
| 6 | `t3_q6_partidos_mes` | 53 | `mes` (`AAAA-MM`) | `mes` `anio` kw, `partidos` int |
| 7 | `t3_q7_rendimiento_ofensivo` | 10 | `equipo` | `ranking` int, `equipo` kw, `GF` `PJ` int, `GF_por_partido` double |
| 8 | `t3_q8_partidos_mas_goles` | 10 | `match_id` | `ranking` int, `match_id` `partido` `fecha` `temporada` `resultado` kw, `goles` int |

Todos los índices tienen además `doc_id` (keyword), igual al `_id`.

Decisiones de modelado:

- **Un documento por fila de resultado.** Cada documento ya trae el valor agregado por Spark, así que Kibana no recalcula nada: solo muestra valores. Por eso en Lens se usa *Maximum* (o *Last value*) y no *Sum* (ver la sección 8).
- **`_id` determinista con la clave natural** de cada resultado: equipo, equipo y temporada, mes, `match_id` o el tipo de resultado. El mismo resultado produce siempre el mismo `_id`. Este es el mecanismo que evita duplicados.
- **Dimensiones para filtrar:** `equipo` (Q1, Q2, Q3, Q7), `temporada` (Q3 por temporada, Q6 por temporada, Q8), `mes` y `anio` (Q6 por mes). `anio = mes[:4]` se deriva en el indexador y no es una consulta nueva.
- **`fecha` y `mes` como `keyword`, no `date`**, para que Kibana muestre exactamente el texto de Spark (ver la sección 8).
- **`ranking` explícito en Q7 y Q8**, para conservar el orden de `takeOrdered` de Spark y ordenar las tablas igual.

## 5. Cargas repetidas

Comportamiento definido ante una nueva ejecución de `/index`:

| Modo | Qué hace | Resultado tras N cargas |
|---|---|---|
| `recrear=true` (por defecto) | `DELETE` y `PUT` del índice con su mapeo, y luego escritura. | El índice tiene exactamente el resultado actual de Spark. `_version = 1`. |
| `recrear=false` | Conserva el índice. Escribe con el mismo `_id`, de modo que Elasticsearch **sobrescribe** el documento en vez de crear otro. Luego elimina los documentos cuyo `_id` ya no aparece en el resultado (`_delete_by_query` con `must_not ids`). | Mismos conteos y valores que con `recrear=true`. El `_version` de cada documento sube en 1 por carga, lo que prueba que se sobrescribió y no se duplicó. |

En ambos modos el índice termina igual al resultado de Spark: no hay duplicados (gracias al `_id` determinista) ni documentos obsoletos (por la recreación o el `_delete_by_query`). Si un equipo deja de aparecer en los datos, su documento desaparece. Si aparece uno nuevo, se agrega.

Para comprobarlo:

```bash
python scripts/validar_resultados.py --cargas 3                 # 3 x /index?recrear=true
python scripts/validar_resultados.py --cargas 3 --modo upsert   # 3 x /index?recrear=false
curl "localhost:9200/_cat/indices/t3_*?v&h=index,docs.count"
curl "localhost:9200/t3_q1_equipos/_doc/Colo%20Colo"             # ver _version
```

## 6. Dashboards de Kibana

Se importan con `python scripts/importar_kibana.py`. El script:

1. espera a que Kibana esté disponible;
2. activa el ajuste avanzado `courier:ignoreFilterIfFieldNotInIndex = true`, que no viaja en los exports;
3. importa `kibana/dashboard1.ndjson` y `kibana/dashboard2.ndjson` con `overwrite=true`, lo que incluye los 10 data views (con `id = nombre del índice`), las búsquedas guardadas y las visualizaciones Lens;
4. verifica que existan los 2 dashboards, los 10 data views y el ajuste.

Es idempotente: se puede ejecutar varias veces. Como alternativa, `scripts/crear_data_views.py` crea solo los data views.

### Dashboard 1: Rendimiento de equipos (Q1, Q2, Q3, Q7)

| Panel | Consulta | Tipo |
|---|---|---|
| Q1 - Estadísticas por equipo | Q1: PJ, V, E, D | Tabla (búsqueda guardada) |
| Q2 - Goles por equipo | Q2: GF, GC, DG | Tabla (búsqueda guardada) |
| Q3 - Rendimiento global por equipo | Q3 global: PTS, % victorias, puntos por partido, ordenado por PTS | Tabla (búsqueda guardada) |
| Q3 - Puntos por temporada | Q3 por temporada | Líneas (Lens, *Maximum* de PTS) |
| Q7 - Rendimiento ofensivo | Q7: top 10 por goles a favor | Barras (Lens) |

Controles: **equipo** y **temporada** (encadenados: al elegir un equipo, la lista de temporadas muestra solo las que jugó).

### Dashboard 2: Resultados y rankings (Q4, Q5, Q6, Q8)

| Panel | Consulta | Tipo |
|---|---|---|
| Q4 - Distribución de resultados | Q4: local, empate, visitante | Dona (Lens) |
| Q5 - Promedio de goles por partido | Q5 | Cifra (Lens Metric) |
| Q6 - Partidos por temporada | Q6 por temporada | Barras (Lens) |
| Q6 - Partidos por mes | Q6 por mes | Barras (Lens) |
| Q8 - Partidos con más goles | Q8: top 10, ordenado por `ranking` | Tabla (búsqueda guardada) |

Controles: **temporada**, **año** y **mes**.

### Qué panel responde a cada filtro

| Filtro | Paneles que cambian | Paneles que no cambian (y por qué) |
|---|---|---|
| equipo | Q1, Q2, Q3 global, Q3 por temporada, Q7 | n/a |
| temporada | Q3 por temporada, Q6 por temporada, Q8 | Q1, Q2, Q3 global, Q7, Q4 y Q5: son totales de todo el período, sin dimensión temporada. Q6 por mes: un mes no pertenece a una sola temporada (ver la sección 8). |
| año / mes | Q6 por mes | El resto no tiene dimensión mensual. |

## 7. Validación Spark vs Elasticsearch/Kibana

### Script automático

```bash
python scripts/validar_resultados.py                                  # Spark en vivo (/analyze?persist=false)
python scripts/validar_resultados.py --referencia referencia_spark.json
python scripts/validar_resultados.py --cargas 2 --salida evidencia/validacion.txt
```

Para cada uno de los 10 índices compara contra la salida de Spark:

- el conteo de documentos;
- los `_id`, sin faltantes, sobrantes ni duplicados;
- que estén todos los campos;
- cada valor (enteros y textos exactos; decimales con tolerancia 1e-9), incluido el `ranking` de Q7 y Q8;
- el tipo de cada campo en el mapeo.

Imprime una tabla OK/DIF por índice y termina con código 0 si todo coincide. Por ejemplo:

```
Q   índice                         docs ES  Spark  valores _version  resultado
---------------------------------------------------------------------------------
Q1  t3_q1_equipos                       29     29      145        1  OK
Q2  t3_q2_goles                         29     29      116        1  OK
Q3  t3_q3_rendimiento_global            29     29      145        1  OK
Q3  t3_q3_rendimiento_temporada        173    173     1038        1  OK
Q4  t3_q4_distribucion                   3      3        9        1  OK
Q5  t3_q5_promedio_goles                 1      1        3        1  OK
Q6  t3_q6_partidos_temporada            10     10       20        1  OK
Q6  t3_q6_partidos_mes                  53     53      159        1  OK
Q7  t3_q7_rendimiento_ofensivo          10     10       50        1  OK
Q8  t3_q8_partidos_mas_goles            10     10       70        1  OK
---------------------------------------------------------------------------------
1755 valores comparados en 10 índices (8 consultas).
RESULTADO: OK, Elasticsearch coincide con Spark.
```

El informe de una ejecución real está en [`evidencia/validacion.txt`](evidencia/).

### Validación visual en Kibana

Además se comprobó a mano que los paneles muestren los mismos valores que Spark:

| Consulta | Comprobación en Kibana | Resultado |
|---|---|---|
| Q1 | 29 de 29 equipos (PJ, V, E, D) | Coincide |
| Q2 | 29 de 29 equipos, incluidas las diferencias de gol negativas | Coincide |
| Q3 | 173 de 173 filas equipo-temporada, y la tabla global | Coincide |
| Q4 | 43,92 % local, 25,38 % empate y 30,70 % visitante (462 / 267 / 323) | Coincide |
| Q5 | 2,646 goles por partido (2.784 goles en 1.052 partidos) | Coincide |
| Q6 | 10 temporadas y 53 meses | Coincide |
| Q7 | Orden y valores del top 10 (Colo Colo 211, Palestino 210, U. Católica 205, ...) | Coincide |
| Q8 | Orden, fechas y resultados (1.º O'Higgins vs Antofagasta, 3-6, 2019-07-28) | Coincide |

Los filtros se probaron con equipo = Colo Colo, temporada = 2024 y año/mes. Los paneles de la tabla de la sección 6 se actualizan con el subconjunto.

## 8. Hallazgos técnicos y limitaciones

- **Lens muestra una suma igual a 0 como vacía.** Al agregar con *Sum*, los valores 0 (por ejemplo, empates de Arica o Rangers y dos celdas de Q3) aparecían en blanco, porque Lens usa `emptyAsNull`. Como cada documento ya trae el valor final de Spark, se usa *Maximum* en Lens y tablas de búsqueda guardada, que muestran el valor crudo.
- **Campos `date` y zona horaria.** Con `fecha` como `date`, Kibana mostraba cada partido un día antes (2022-07-29 aparecía como 28 de julio, 20:00, por la zona UTC-4 del navegador). `fecha` y `mes` se guardan como `keyword`.
- **Lens liga los campos `date` al selector de tiempo.** Con `mes` como `date`, el gráfico por mes quedaba vacío fuera del rango del selector. Es otra razón para usar `keyword`.
- **`courier:ignoreFilterIfFieldNotInIndex`.** Un control de Kibana crea un filtro global del dashboard. Sin este ajuste, filtrar por `temporada` deja en blanco los paneles cuyo índice no tiene ese campo (Q1, Q2, Q7, Q4, Q5). Es un ajuste del espacio de Kibana y no se incluye en los exports `.ndjson`, por eso `importar_kibana.py` lo activa por la API.
- **Q1, Q2, Q3 global, Q4, Q5 y Q7 no tienen dimensión temporada.** La Tarea 2 los define como totales del período completo, y la tarea prohíbe crear consultas nuevas. Por eso el filtro de temporada no los cambia. Es una limitación esperada: Q3 por temporada y Q6 por temporada permiten el análisis por temporada.
- **Temporada ≠ año calendario.** La temporada 2020 (pandemia) terminó en 2021, así que algunos meses de 2021 pertenecen a la temporada 2020. Por eso el índice de meses tiene `anio` (año calendario) y no `temporada`, y el filtro de temporada no se aplica al gráfico por mes.
- **Q8 es un top 10 global.** Al filtrar por temporada se ven los partidos de ese top que son de esa temporada, no un top 10 nuevo por temporada, que sería una consulta nueva.
- **Datos de origen.** Soccerway muestra unos 105 partidos por temporada (ver `docs/README_tarea2.md`), así que las estadísticas describen ese subconjunto, igual que en la Tarea 2.

## 9. Estructura del repositorio

```
.
├── docker-compose.yml            MongoDB, scraper, collector, Spark, Elasticsearch, Kibana
├── .env.example
├── spark-service/
│   ├── Dockerfile                Java + PySpark + conector elasticsearch-spark 8.15.3
│   └── app/
│       ├── pipeline.py           limpieza y 8 consultas (Tarea 2, sin cambios)
│       ├── main.py               API: /analyze, /read-benchmark, /index
│       ├── indexer.py            resultados → documentos → Elasticsearch (Tarea 3)
│       └── validate.py           validación de las consultas con datos conocidos (Tarea 2)
├── kibana/
│   ├── dashboard1.ndjson         Dashboard 1 + data views + búsquedas
│   └── dashboard2.ndjson         Dashboard 2 + data views + búsquedas
├── scripts/
│   ├── importar_kibana.py        ajuste avanzado + importación de dashboards
│   ├── validar_resultados.py     Spark vs Elasticsearch (8 consultas, OK/DIF)
│   └── crear_data_views.py       alternativa: crea solo los data views
├── evidencia/                    salidas reales de /index y de la validación
├── scraper-service/, collector-service/, shared/, experiments/   (Tareas 1 y 2)
└── docs/README_tarea2.md
```

## 10. Uso de herramientas de IA

Como en las tareas anteriores, se usó **Claude** (Anthropic) como herramienta de apoyo:

- **Desarrollo:** apoyo en la escritura y revisión del indexador Spark → Elasticsearch, el modo de carga por `_id`, los scripts de importación y validación, la edición de los `.ndjson` de Kibana y este README.
- **Depuración:** diagnóstico de los problemas de la sección 8 (sumas en 0 que se mostraban vacías, desfase por zona horaria, campos `date` en Lens y filtros que dejaban paneles en blanco).

Los integrantes revisamos, ejecutamos y validamos todo el código y los resultados en nuestro entorno, y somos responsables del contenido entregado, según el reglamento de la universidad.
