# Tarea 3: Visualización Distribuida de Datos (Grupo 10)

Flujo completo: **Soccerway → scraper → collector → MongoDB → Spark (8 consultas de la Tarea 2) → Elasticsearch → Kibana**, desplegado con Docker Compose y sin Logstash.

## Integrantes

|Nombre|Correo|
|-|-|
|Benjamín Casanova|benjamin.casanova@mail.udp.cl|
|Lucas Echeverría|lucas.echeverria@mail.udp.cl|

## Enlaces

* **Video de demostración:** [https://youtu.be/\_4L8BzuOQJc](https://youtu.be/_4L8BzuOQJc)
* **Documentación de la Tarea 2** (scraper, limpieza, consultas y experimentos): [`docs/README\_tarea2.md`](docs/README_tarea2.md)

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

\---

## 1\. Arquitectura

```mermaid
flowchart LR
    SW\[Soccerway] --> SC\[scraper-service<br/>:8000]
    SC --> CO\[collector-service<br/>:8001]
    CO --> MG\[(MongoDB<br/>partidos)]
    MG --> SP\[spark-service<br/>:8002<br/>8 consultas RDD]
    SP -->|elasticsearch-spark<br/>es.mapping.id = doc\_id| ES\[(Elasticsearch<br/>:9200<br/>10 índices t3\_\*)]
    SP -.->|Tarea 2| MR\[(MongoDB<br/>resultados)]
    ES --> KB\[Kibana<br/>:5601<br/>2 dashboards]
```

|Servicio|Imagen / build|Puerto|Rol en la Tarea 3|
|-|-|-|-|
|`mongodb`|`mongo:7`|27017|Almacena los partidos crudos (`partidos`). No se modifica.|
|`scraper-service`|`./scraper-service`|8000|Scraper de la Tarea 1 y 2 (sin cambios).|
|`collector-service`|`./collector-service`|8001|Recolección e ingesta en MongoDB (sin cambios).|
|`spark-service`|`./spark-service`|8002|Reutiliza la limpieza y las 8 consultas de la Tarea 2. Agrega el endpoint `POST /index`, que escribe los resultados en Elasticsearch con el conector `elasticsearch-spark-30\_2.12:8.15.3`.|
|`elasticsearch`|`elasticsearch:8.15.3`|9200|Nodo único (`discovery.type=single-node`), sin seguridad, volumen `es\_data`.|
|`kibana`|`kibana:8.15.3`|5601|Dashboards sobre los índices `t3\_\*`. Sus objetos guardados viven en Elasticsearch (volumen `es\_data`).|

**Separación de datos.** Los partidos originales quedan en MongoDB (`partidos`). Los resultados analíticos van a índices propios de Elasticsearch (`t3\_\*`), y la Tarea 2 sigue guardando sus resultados en `resultados`. Ninguna etapa sobrescribe los datos de origen.

**Sin consultas nuevas.** `/index` llama a la misma función `run\_pipeline` que `/analyze` (mismas reglas de limpieza R1 a R6 y las mismas 8 funciones de `pipeline.py`). Solo se agregó `spark-service/app/indexer.py`, que convierte cada salida en documentos.

## 2\. Requisitos y puesta en marcha

Se probó en **Windows 11 con Docker Desktop (WSL 2)**. Las diferencias para Linux están en la [sección 2.5](#25-linux), y no se probaron en este equipo.

### 2.1 Requisitos

|Recurso|Mínimo recomendado|Observaciones|
|-|-|-|
|Sistema|Windows 10/11 de 64 bits, o Linux con Docker Engine y Compose v2||
|RAM|8 GB en el equipo|Con el stack en reposo, Docker Desktop mostró cerca de 1,5 GB en uso. Elasticsearch usa `-Xms512m -Xmx512m`.|
|Disco libre|**15 a 20 GB**|Con poco espacio Docker falla (ver [2.6](#26-problemas-frecuentes)).|
|Internet|Sí, en la primera ejecución|Descarga imágenes y construye scraper, collector y Spark (unos 5 minutos).|
|Python|3.10 o superior, en el equipo|Solo para los scripts de `scripts/`. Usan únicamente la biblioteca estándar: no hay que hacer `pip install`.|
|Git|Cualquier versión reciente|Para clonar el repositorio.|

Puertos libres en el equipo: `27017` MongoDB, `8000` scraper, `8001` collector, `8002` Spark, `9200` Elasticsearch y `5601` Kibana.

### 2.2 Instalar Docker

**Windows**

1. Descargar **Docker Desktop** desde [https://www.docker.com/products/docker-desktop/](https://www.docker.com/products/docker-desktop/), con el instalador que corresponde a la arquitectura del equipo (AMD64 o ARM64). Si Windows dice "No se puede ejecutar esta aplicación en el equipo", se eligió la equivocada.
2. Instalar con la opción **WSL 2** marcada.
3. Si el instalador falla con "One prerequisite is not fulfilled" (falta *Virtual Machine Platform*), abrir PowerShell **como administrador**, ejecutar `wsl --install`, reiniciar y volver a ejecutar el instalador.
4. Abrir Docker Desktop y esperar a que diga **Engine running**.
5. Comprobar en `cmd`: `docker info` debe mostrar la sección `Server:` con datos, y `docker compose version` debe responder. Si `docker info` dice `failed to connect to the docker API`, Docker Desktop está cerrado o aún arrancando.

Si C: tiene poco espacio, Docker Desktop permite mover su disco virtual: crear una carpeta (por ejemplo `D:\\DockerDesktop`), cambiar *Settings → Resources → VM resources → Disk image location* y pulsar *Apply \& Restart Engine*.

**Linux**

Instalar **Docker Engine** y el plugin **Compose v2** ([https://docs.docker.com/engine/install/](https://docs.docker.com/engine/install/)) y activar el servicio:

```bash
sudo systemctl enable --now docker
sudo usermod -aG docker $USER      # cerrar sesión y volver a entrar para no usar sudo
docker info \&\& docker compose version
```

### 2.3 Obtener el proyecto y levantar los servicios

```bash
git clone https://github.com/TH3L1AR7/Tarea-3-SD.git
cd Tarea-3-SD
copy .env.example .env               # Linux: cp .env.example .env
docker compose up -d --build
docker compose ps                    # esperar a que los 6 servicios estén en running
```

La primera vez demora unos 5 minutos (en el equipo de prueba, la construcción tardó cerca de 270 segundos). Elasticsearch y Kibana pueden tardar uno o dos minutos más en estar listos.

> En Windows, Git puede avisar `LF will be replaced by CRLF`. Es inofensivo: el `.gitattributes` mantiene los `.ndjson` de Kibana con saltos de línea LF.

### 2.4 Cargar los datos, indexar y abrir Kibana

La colección `partidos` empieza vacía. Hay dos formas de llenarla:

```bash
# Opción A: recolectar desde Soccerway (varios minutos; depende de que el sitio siga accesible)
curl -X POST localhost:8001/collect

# Opción B (recomendada): usar el snapshot incluido en el repositorio (data/raw_snapshot.json, recolectado de Soccerway el 27-10-2026)
docker compose cp data/raw_snapshot.json collector-service:/data/raw_snapshot.json
curl -X POST localhost:8001/reingest
```

Comprobar con `curl localhost:8001/count`. Con los datos de este proyecto debe dar `"total\_en\_db":1054` y `"finalizado":1052`.

Después, el flujo de la Tarea 3:

```bash
curl -X POST localhost:8002/index            # Spark: 8 consultas -> Elasticsearch (10 índices, 347 documentos)
python scripts/importar\_kibana.py            # data views, ajuste avanzado y 2 dashboards
python scripts/validar\_resultados.py         # Spark vs Elasticsearch: debe terminar en "RESULTADO: OK"
```

Luego se abre [http://localhost:5601/app/dashboards](http://localhost:5601/app/dashboards). Si Kibana abre un dashboard con "Unsaved changes", usar **Reset** y **Switch to view mode**: no hace falta guardar nada.

### 2.5 Linux

Todo lo anterior aplica igual. Cambia la sintaxis y algunos detalles del sistema:

||Windows (`cmd`)|Linux (bash)|
|-|-|-|
|Copiar `.env`|`copy .env.example .env`|`cp .env.example .env`|
|curl|`curl.exe` (en `cmd` también sirve `curl`)|`curl`|
|Python|`python`|`python3`|
|Rutas de scripts|`scripts\\importar\_kibana.py`|`scripts/importar\_kibana.py`|
|Docker|Docker Desktop abierto, con el motor activo|Servicio `docker` activo, usuario en el grupo `docker` (o `sudo`)|
|Memoria de Docker|Limitada por Windows/WSL|La RAM del equipo|

En PowerShell, `curl` es un alias de otro comando: usar `curl.exe` o `cmd`.

Si el contenedor `elasticsearch` se reinicia en Linux, subir `vm.max\_map\_count`:

```bash
sudo sysctl -w vm.max\_map\_count=262144
echo "vm.max\_map\_count=262144" | sudo tee /etc/sysctl.d/99-elasticsearch.conf
```

Las imágenes base son multiarquitectura, pero el proyecto solo se probó en x86\_64.

### 2.6 Problemas frecuentes

|Síntoma|Causa y solución|
|-|-|
|`failed to connect to the docker API ... dockerDesktopLinuxEngine`|Docker Desktop está cerrado o arrancando. Abrirlo y esperar *Engine running*.|
|`read-only file system` al descargar imágenes, o `daemon.json is invalid ... bus error`|Disco casi lleno y disco virtual de Docker dañado. Liberar espacio (mínimo 15 GB) o mover el disco de Docker a otra unidad (2.2). Si aparece *dockerd configuration error*, usar **Reset dockerd configuration**. Con Docker vacío, *Clean / Purge data* no pierde nada.|
|La descarga de imágenes se detiene|Revisar la conexión y repetir `docker compose up -d --build`: continúa donde quedó.|
|`/reingest` responde "No hay snapshot"|Falta copiar `raw\_snapshot.json` (opción B) o ejecutar `/collect` (opción A).|
|`/index` o `importar\_kibana.py` dan error de conexión|Elasticsearch o Kibana aún arrancan. Esperar 1 minuto y repetir.|
|Un puerto está ocupado|Cerrar el programa que lo usa, o cambiar el puerto de la izquierda en `docker-compose.yml`.|

### 2.7 Operación diaria

|Comando|Efecto sobre los datos|
|-|-|
|`docker compose stop` / `down`|Conserva MongoDB, Elasticsearch y los dashboards.|
|`docker compose down -v`|**Borra los volúmenes**: partidos, snapshot, índices y dashboards. Después hay que repetir 2.3 y 2.4.|
|`docker compose logs -f spark-service`|Sigue los registros de un servicio (cambiar el nombre según el caso).|
|`docker compose up -d --build spark-service`|Reconstruye y reinicia solo Spark tras cambiar su código.|

\---

## 3\. Indexación Spark → Elasticsearch

```
POST localhost:8002/index                    # las 8 consultas, recrea los índices
POST "localhost:8002/index?only=q3,q7"       # solo algunas consultas
POST "localhost:8002/index?recrear=false"    # upsert por \_id sin borrar los índices
```

Pasos de `/index`:

1. Lee MongoDB, crea el RDD, aplica la limpieza y ejecuta las 8 consultas (`run\_pipeline`, igual que `/analyze`).
2. Por cada índice, `indexer.py` arma las filas (agrega `doc\_id` y, cuando corresponde, `ranking` o `anio`) y crea el índice con un **mapeo explícito**: 1 shard, 0 réplicas, y `keyword`, `integer` o `double` según el campo.
3. Escribe con `DataFrame.write.format("org.elasticsearch.spark.sql")` y las opciones `es.mapping.id=doc\_id`, `es.write.operation=index` y `es.nodes.wan.only=true`.
4. Hace `\_refresh` y `\_count`, y compara los documentos en Elasticsearch con las filas que entregó Spark.

La respuesta incluye los tiempos de carga, que corresponden al aspecto "carga y actualización" de la pauta:

```jsonc
{
  "partidos\_analizados": 1052,
  "t\_pipeline\_seg": "...",            // lectura MongoDB + limpieza + 8 consultas
  "t\_consultas\_spark\_seg": "...",
  "modo": "recrear",
  "todos\_ok": true,
  "indices": \[
    {"indice": "t3\_q1\_equipos", "documentos\_antes": 29, "documentos\_esperados": 29,
     "documentos\_en\_es": 29, "obsoletos\_eliminados": 0, "ok": true, "t\_seg": "..."},
    "..."
  ],
  "t\_indexacion\_seg": "..."           // tiempo total de escritura en Elasticsearch
}
```

La respuesta de una ejecución real está en [`evidencia/indexacion.json`](evidencia/).

## 4\. Índices, documentos e IDs

Hay un índice por resultado. Q3 y Q6 entregan dos resultados cada una (global y por temporada; por temporada y por mes), así que son 10 índices para las 8 consultas.

|Q|Índice|Docs|`\_id` (`doc\_id`)|Campos|
|-|-|-:|-|-|
|1|`t3\_q1\_equipos`|29|`equipo`|`equipo` kw, `PJ` `V` `E` `D` int|
|2|`t3\_q2\_goles`|29|`equipo`|`equipo` kw, `GF` `GC` `DG` int|
|3|`t3\_q3\_rendimiento\_global`|29|`equipo`|`equipo` kw, `PJ` `PTS` int, `pct\_victorias` `prom\_puntos\_partido` double|
|3|`t3\_q3\_rendimiento\_temporada`|173|`equipo\|temporada`|igual que el global + `temporada` kw|
|4|`t3\_q4\_distribucion`|3|`victoria\_local` / `empate` / `victoria\_visitante`|`tipo` kw, `cantidad` int, `porcentaje` double|
|5|`t3\_q5\_promedio\_goles`|1|`global`|`partidos` `goles\_totales` int, `promedio\_goles\_partido` double|
|6|`t3\_q6\_partidos\_temporada`|10|`temporada`|`temporada` kw, `partidos` int|
|6|`t3\_q6\_partidos\_mes`|53|`mes` (`AAAA-MM`)|`mes` `anio` kw, `partidos` int|
|7|`t3\_q7\_rendimiento\_ofensivo`|10|`equipo`|`ranking` int, `equipo` kw, `GF` `PJ` int, `GF\_por\_partido` double|
|8|`t3\_q8\_partidos\_mas\_goles`|10|`match\_id`|`ranking` int, `match\_id` `partido` `fecha` `temporada` `resultado` kw, `goles` int|

Todos los índices tienen además `doc\_id` (keyword), igual al `\_id`.

Decisiones de modelado:

* **Un documento por fila de resultado.** Cada documento ya trae el valor agregado por Spark, así que Kibana no recalcula nada: solo muestra valores. Por eso en Lens se usa *Maximum* (o *Last value*) y no *Sum* (ver la sección 8).
* **`\_id` determinista con la clave natural** de cada resultado: equipo, equipo y temporada, mes, `match\_id` o el tipo de resultado. El mismo resultado produce siempre el mismo `\_id`. Este es el mecanismo que evita duplicados.
* **Dimensiones para filtrar:** `equipo` (Q1, Q2, Q3, Q7), `temporada` (Q3 por temporada, Q6 por temporada, Q8), `mes` y `anio` (Q6 por mes). `anio = mes\[:4]` se deriva en el indexador y no es una consulta nueva.
* **`fecha` y `mes` como `keyword`, no `date`**, para que Kibana muestre exactamente el texto de Spark (ver la sección 8).
* **`ranking` explícito en Q7 y Q8**, para conservar el orden de `takeOrdered` de Spark y ordenar las tablas igual.

## 5\. Cargas repetidas

Comportamiento definido ante una nueva ejecución de `/index`:

|Modo|Qué hace|Resultado tras N cargas|
|-|-|-|
|`recrear=true` (por defecto)|`DELETE` y `PUT` del índice con su mapeo, y luego escritura.|El índice tiene exactamente el resultado actual de Spark. `\_version = 1`.|
|`recrear=false`|Conserva el índice. Escribe con el mismo `\_id`, de modo que Elasticsearch **sobrescribe** el documento en vez de crear otro. Luego elimina los documentos cuyo `\_id` ya no aparece en el resultado (`\_delete\_by\_query` con `must\_not ids`).|Mismos conteos y valores que con `recrear=true`. El `\_version` de cada documento sube en 1 por carga, lo que prueba que se sobrescribió y no se duplicó.|

En ambos modos el índice termina igual al resultado de Spark: no hay duplicados (gracias al `\_id` determinista) ni documentos obsoletos (por la recreación o el `\_delete\_by\_query`). Si un equipo deja de aparecer en los datos, su documento desaparece. Si aparece uno nuevo, se agrega.

Para comprobarlo:

```bash
python scripts/validar\_resultados.py --cargas 3                 # 3 x /index?recrear=true
python scripts/validar\_resultados.py --cargas 3 --modo upsert   # 3 x /index?recrear=false
curl "localhost:9200/\_cat/indices/t3\_\*?v\&h=index,docs.count"
curl "localhost:9200/t3\_q1\_equipos/\_doc/Colo%20Colo"             # ver \_version
```

## 6\. Dashboards de Kibana

Se importan con `python scripts/importar\_kibana.py`. El script:

1. espera a que Kibana esté disponible;
2. activa el ajuste avanzado `courier:ignoreFilterIfFieldNotInIndex = true`, que no viaja en los exports;
3. importa `kibana/dashboard1.ndjson` y `kibana/dashboard2.ndjson` con `overwrite=true`, lo que incluye los 10 data views (con `id = nombre del índice`), las búsquedas guardadas y las visualizaciones Lens;
4. verifica que existan los 2 dashboards, los 10 data views y el ajuste.

Es idempotente: se puede ejecutar varias veces. Como alternativa, `scripts/crear\_data\_views.py` crea solo los data views.

### Dashboard 1: Rendimiento de equipos (Q1, Q2, Q3, Q7)

|Panel|Consulta|Tipo|
|-|-|-|
|Q1 - Estadísticas por equipo|Q1: PJ, V, E, D|Tabla (búsqueda guardada)|
|Q2 - Goles por equipo|Q2: GF, GC, DG|Tabla (búsqueda guardada)|
|Q3 - Rendimiento global por equipo|Q3 global: PTS, % victorias, puntos por partido, ordenado por PTS|Tabla (búsqueda guardada)|
|Q3 - Puntos por temporada|Q3 por temporada|Líneas (Lens, *Maximum* de PTS)|
|Q7 - Rendimiento ofensivo|Q7: top 10 por goles a favor|Barras (Lens)|

Controles: **equipo** y **temporada** (encadenados: al elegir un equipo, la lista de temporadas muestra solo las que jugó).

### Dashboard 2: Resultados y rankings (Q4, Q5, Q6, Q8)

|Panel|Consulta|Tipo|
|-|-|-|
|Q4 - Distribución de resultados|Q4: local, empate, visitante|Dona (Lens)|
|Q5 - Promedio de goles por partido|Q5|Cifra (Lens Metric)|
|Q6 - Partidos por temporada|Q6 por temporada|Barras (Lens)|
|Q6 - Partidos por mes|Q6 por mes|Barras (Lens)|
|Q8 - Partidos con más goles|Q8: top 10, ordenado por `ranking`|Tabla (búsqueda guardada)|

Controles: **temporada**, **año** y **mes**.

### Qué panel responde a cada filtro

|Filtro|Paneles que cambian|Paneles que no cambian (y por qué)|
|-|-|-|
|equipo|Q1, Q2, Q3 global, Q3 por temporada, Q7|n/a|
|temporada|Q3 por temporada, Q6 por temporada, Q8|Q1, Q2, Q3 global, Q7, Q4 y Q5: son totales de todo el período, sin dimensión temporada. Q6 por mes: un mes no pertenece a una sola temporada (ver la sección 8).|
|año / mes|Q6 por mes|El resto no tiene dimensión mensual.|

## 7\. Validación Spark vs Elasticsearch/Kibana

### Script automático

```bash
python scripts/validar\_resultados.py                                  # Spark en vivo (/analyze?persist=false)
python scripts/validar\_resultados.py --referencia referencia\_spark.json
python scripts/validar\_resultados.py --cargas 2 --salida evidencia/validacion.txt
```

Para cada uno de los 10 índices compara contra la salida de Spark:

* el conteo de documentos;
* los `\_id`, sin faltantes, sobrantes ni duplicados;
* que estén todos los campos;
* cada valor (enteros y textos exactos; decimales con tolerancia 1e-9), incluido el `ranking` de Q7 y Q8;
* el tipo de cada campo en el mapeo.

Imprime una tabla OK/DIF por índice y termina con código 0 si todo coincide. Por ejemplo:

```
Q   índice                         docs ES  Spark  valores \_version  resultado
---------------------------------------------------------------------------------
Q1  t3\_q1\_equipos                       29     29      145        1  OK
Q2  t3\_q2\_goles                         29     29      116        1  OK
Q3  t3\_q3\_rendimiento\_global            29     29      145        1  OK
Q3  t3\_q3\_rendimiento\_temporada        173    173     1038        1  OK
Q4  t3\_q4\_distribucion                   3      3        9        1  OK
Q5  t3\_q5\_promedio\_goles                 1      1        3        1  OK
Q6  t3\_q6\_partidos\_temporada            10     10       20        1  OK
Q6  t3\_q6\_partidos\_mes                  53     53      159        1  OK
Q7  t3\_q7\_rendimiento\_ofensivo          10     10       50        1  OK
Q8  t3\_q8\_partidos\_mas\_goles            10     10       70        1  OK
---------------------------------------------------------------------------------
1755 valores comparados en 10 índices (8 consultas).
RESULTADO: OK, Elasticsearch coincide con Spark.
```

El informe de una ejecución real está en [`evidencia/validacion.txt`](evidencia/).

### Validación visual en Kibana

Además se comprobó a mano que los paneles muestren los mismos valores que Spark:

|Consulta|Comprobación en Kibana|Resultado|
|-|-|-|
|Q1|29 de 29 equipos (PJ, V, E, D)|Coincide|
|Q2|29 de 29 equipos, incluidas las diferencias de gol negativas|Coincide|
|Q3|173 de 173 filas equipo-temporada, y la tabla global|Coincide|
|Q4|43,92 % local, 25,38 % empate y 30,70 % visitante (462 / 267 / 323)|Coincide|
|Q5|2,646 goles por partido (2.784 goles en 1.052 partidos)|Coincide|
|Q6|10 temporadas y 53 meses|Coincide|
|Q7|Orden y valores del top 10 (Colo Colo 211, Palestino 210, U. Católica 205, ...)|Coincide|
|Q8|Orden, fechas y resultados (1.º O'Higgins vs Antofagasta, 3-6, 2019-07-28)|Coincide|

Los filtros se probaron con equipo = Colo Colo, temporada = 2024 y año/mes. Los paneles de la tabla de la sección 6 se actualizan con el subconjunto.

## 8\. Hallazgos técnicos y limitaciones

* **Lens muestra una suma igual a 0 como vacía.** Al agregar con *Sum*, los valores 0 (por ejemplo, empates de Arica o Rangers y dos celdas de Q3) aparecían en blanco, porque Lens usa `emptyAsNull`. Como cada documento ya trae el valor final de Spark, se usa *Maximum* en Lens y tablas de búsqueda guardada, que muestran el valor crudo.
* **Campos `date` y zona horaria.** Con `fecha` como `date`, Kibana mostraba cada partido un día antes (2022-07-29 aparecía como 28 de julio, 20:00, por la zona UTC-4 del navegador). `fecha` y `mes` se guardan como `keyword`.
* **Lens liga los campos `date` al selector de tiempo.** Con `mes` como `date`, el gráfico por mes quedaba vacío fuera del rango del selector. Es otra razón para usar `keyword`.
* **`courier:ignoreFilterIfFieldNotInIndex`.** Un control de Kibana crea un filtro global del dashboard. Sin este ajuste, filtrar por `temporada` deja en blanco los paneles cuyo índice no tiene ese campo (Q1, Q2, Q7, Q4, Q5). Es un ajuste del espacio de Kibana y no se incluye en los exports `.ndjson`, por eso `importar\_kibana.py` lo activa por la API.
* **Q1, Q2, Q3 global, Q4, Q5 y Q7 no tienen dimensión temporada.** La Tarea 2 los define como totales del período completo, y la tarea prohíbe crear consultas nuevas. Por eso el filtro de temporada no los cambia. Es una limitación esperada: Q3 por temporada y Q6 por temporada permiten el análisis por temporada.
* **Temporada ≠ año calendario.** La temporada 2020 (pandemia) terminó en 2021, así que algunos meses de 2021 pertenecen a la temporada 2020. Por eso el índice de meses tiene `anio` (año calendario) y no `temporada`, y el filtro de temporada no se aplica al gráfico por mes.
* **Q8 es un top 10 global.** Al filtrar por temporada se ven los partidos de ese top que son de esa temporada, no un top 10 nuevo por temporada, que sería una consulta nueva.
* **Datos de origen.** Soccerway muestra unos 105 partidos por temporada (ver `docs/README\_tarea2.md`), así que las estadísticas describen ese subconjunto, igual que en la Tarea 2.

## 9\. Estructura del repositorio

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
│   ├── importar\_kibana.py        ajuste avanzado + importación de dashboards
│   ├── validar\_resultados.py     Spark vs Elasticsearch (8 consultas, OK/DIF)
│   └── crear\_data\_views.py       alternativa: crea solo los data views
├── evidencia/                    salidas reales de /index y de la validación
├── data/                         raw_snapshot.json: snapshot crudo de Soccerway (1054 partidos)
├── scraper-service/, collector-service/, shared/, experiments/   (Tareas 1 y 2)
└── docs/README\_tarea2.md
```

## 10\. Uso de herramientas de IA

Como en las tareas anteriores, se usó **Claude** (Anthropic) como herramienta de apoyo:

* **Desarrollo:** apoyo en la escritura y revisión del indexador Spark → Elasticsearch, el modo de carga por `\_id`, los scripts de importación y validación, la edición de los `.ndjson` de Kibana y este README.
* **Depuración:** diagnóstico de los problemas de la sección 8 (sumas en 0 que se mostraban vacías, desfase por zona horaria, campos `date` en Lens y filtros que dejaban paneles en blanco).

