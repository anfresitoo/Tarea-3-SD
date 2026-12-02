# Tarea 3 - Visualización Distribuida de Datos: Fútbol Chileno (Spark + Elasticsearch + Kibana)

Este proyecto extiende la arquitectura distribuida desarrollada en la **Tarea 1** (Scraping + Caché Redis) y la **Tarea 2** (MongoDB + Apache Spark RDD) incorporando una capa de **indexación distribuida en Elasticsearch 8.15** y **dashboards interactivos en Kibana 8.15** para explorar, filtrar y validar las ocho consultas analíticas del fútbol profesional chileno.

---

## 🏗️ Arquitectura del Sistema (Tarea 3)

```text
┌──────────────────┐     ┌─────────────────────────┐     ┌────────────────────────────────┐
│    Soccerway     │────▶│     scraper_service     │────▶│           MongoDB 7            │
│ (o seed_data.py) │     │     (FastAPI / 8001)    │     │ - partidos (datos crudos)      │
└──────────────────┘     └─────────────────────────┘     │ - resultados_spark             │
                                                         │ - resultados_indexacion_es     │
                                                         └───────────────┬────────────────┘
                                                                         │ Lectura Masiva
                                                                         ▼
┌──────────────────┐     ┌─────────────────────────┐     ┌────────────────────────────────┐
│   Kibana 8.15    │◀────│   Elasticsearch 8.15    │◀────│        spark_processor         │
│  (Puerto 5601)   │     │      (Puerto 9200)      │Bulk │  1. Limpieza RDD (Tarea 2)     │
│                  │     │  8 Índices (futbol_q*)  │_id  │  2. 8 Consultas Globales       │
│ - Data Views     │     │  Mappings Explícitos    │     │  3. Salidas con Dimensiones    │
│ - 3 Dashboards   │     └─────────────────────────┘     │  4. Indexación Distribuida     │
│ - Filtros        │                                     └────────────────────────────────┘
└────────▲─────────┘
         │ API Saved Objects
┌────────┴─────────┐
│   kibana_setup   │
└──────────────────┘
```

### Principios de Continuidad y Separación de Responsabilidades
- **Datos crudos intactos en MongoDB:** La colección `partidos` permanece separada e inalterada respecto de las colecciones de resultados (`resultados_spark`, `resultados_indexacion_es`) y de la capa de indexación en Elasticsearch.
- **Reutilización total del pipeline Spark RDD:** Se conservan intactos [`spark_processor/cleaning.py`](file:///c:/Users/andre/tarea-1-cache-distribuido/spark_processor/cleaning.py) y [`spark_processor/queries.py`](file:///c:/Users/andre/tarea-1-cache-distribuido/spark_processor/queries.py). La preparación dimensional hacia Elasticsearch vive en [`spark_processor/es_queries.py`](file:///c:/Users/andre/tarea-1-cache-distribuido/spark_processor/es_queries.py) y la escritura masiva en [`spark_processor/es_indexer.py`](file:///c:/Users/andre/tarea-1-cache-distribuido/spark_processor/es_indexer.py).
- **Alcance de Tarea 3:** Por defecto `RUN_EXPERIMENTS=false` evita repetir los experimentos de escalamiento de la Tarea 2, aunque se mantienen disponibles activando `RUN_EXPERIMENTS=true`.

---

## 🗂️ Índices en Elasticsearch y Control de Duplicados

Para habilitar filtros interactivos en Kibana (`temporada`, `equipo`, `competicion`, `anio`, `periodo_mes`) manteniendo **consistencia matemática del 100%** con los resultados originales de Spark, las 8 consultas se indexan con granularidad dimensional y un **`_id` determinista** en cada documento. Ante re-ejecuciones del proceso, Elasticsearch actualiza (`updated`) los mismos documentos vía `_bulk` sin generar registros duplicados.

| Índice Elasticsearch | Consulta | Granularidad | Dimensiones de Filtro | Campos Métricos | `_id` Determinista |
|---|---|---|---|---|---|
| `futbol_q1_estadisticas` | **Q1** | `(equipo, temporada, competicion)` | `equipo`, `temporada`, `competicion` | `PJ`, `victorias`, `empates`, `derrotas` | `q1_{temp}_{comp}_{equipo}` |
| `futbol_q2_goles` | **Q2** | `(equipo, temporada, competicion)` | `equipo`, `temporada`, `competicion` | `GF`, `GC`, `diferencia` | `q2_{temp}_{comp}_{equipo}` |
| `futbol_q3_rendimiento` | **Q3** | `(equipo, temporada, competicion)` | `equipo`, `temporada`, `competicion` | `puntos_acumulados`, `PJ`, `victorias`, `porcentaje_victorias`, `promedio_puntos_por_partido` | `q3_{temp}_{comp}_{equipo}` |
| `futbol_q4_distribucion` | **Q4** | `(temporada, competicion, tipo_resultado)` | `temporada`, `competicion`, `tipo_resultado` | `partidos`, `total_temporada`, `porcentaje_temporada` | `q4_{temp}_{comp}_{tipo}` |
| `futbol_q5_promedio_goles` | **Q5** | `(temporada, competicion)` | `temporada`, `competicion` | `total_goles`, `partidos`, `promedio_goles_por_partido` | `q5_{temp}_{comp}` |
| `futbol_q6_partidos_periodo` | **Q6** | `(periodo_mes, anio, temporada, competicion)` | `temporada`, `anio`, `periodo_mes`, `competicion` | `partidos`, `fecha_periodo` | `q6_{temp}_{comp}_{periodo}` |
| `futbol_q7_ofensivo` | **Q7** | `(equipo, temporada, competicion)` | `equipo`, `temporada`, `competicion` | `goles_a_favor`, `PJ`, `promedio_goles_equipo`, `posicion_temporada` | `q7_{temp}_{comp}_{equipo}` |
| `futbol_q8_mas_goles` | **Q8** | Partido finalizado | `temporada`, `anio`, `equipo` (`[local, visita]`), `competicion` | `partido_resumen`, `equipo_local`, `equipo_visitante`, `goles_local`, `goles_visitante`, `total_goles`, `marcador`, `es_top20_global` | `q8_{temp}_{fecha}_{local}_vs_{visita}` |

---

## 📋 Requisitos Previos

- [Docker Desktop](https://www.docker.com/) o Docker Engine con Docker Compose v2+ iniciado (se recomienda asignar al menos 4 GB de RAM para Elasticsearch + Kibana + Spark).
- Python 3.10+ en el host con `requests` (`pip install requests`) para ejecutar [`run_scraper.py`](file:///c:/Users/andre/tarea-1-cache-distribuido/run_scraper.py) y [`validate_tarea3.py`](file:///c:/Users/andre/tarea-1-cache-distribuido/validate_tarea3.py).
- Puertos locales libres: `27017` (MongoDB), `8001` (Scraper), `9200` (Elasticsearch) y `5601` (Kibana).

---

## 🚀 Despliegue y Ejecución Paso a Paso (Tarea 3)

### Paso 1: Levantar Infraestructura Base (MongoDB, Scraper, Elasticsearch y Kibana)

```bash
docker compose up -d --build mongodb scraper_service elasticsearch kibana
```

Esperar a que todos los servicios queden en estado `healthy` / `running`:
```bash
docker compose ps
```

### Paso 2: Cargar Datos en MongoDB (si el volumen está vacío)

Si es la primera ejecución en una máquina nueva (o tras limpiar volúmenes), poblar MongoDB con al menos 1.000 partidos válidos:

```bash
# Modo garantizado con datos de respaldo realistas (1.200 partidos):
python run_scraper.py --seed

# O modo scraping directo contra Soccerway:
python run_scraper.py
```

### Paso 3: Ejecutar Spark (Limpieza RDD, 8 Consultas e Indexación en Elasticsearch)

```bash
docker compose run --rm --build spark_processor
```

Este comando ejecuta:
1. Caso de prueba de referencia de Spark RDD.
2. Lectura masiva desde MongoDB (`partidos`) y limpieza distribuida.
3. Las 8 consultas analíticas globales y persistencia en `resultados_spark`.
4. Preparación dimensional e indexación distribuida (`mapPartitions` + `_bulk`) hacia los 8 índices en Elasticsearch, imprimiendo tiempos y conteos de documentos creados/actualizados.

### Paso 4: Aprovisionar Automáticamente Data Views y Dashboards en Kibana

```bash
docker compose up --build kibana_setup
```

Este servicio configura `courier:ignoreFilterIfFieldNotInIndex=true`, crea las 9 Data Views (`dv-futbol-all` y `dv-q1`..`dv-q8`), registra las visualizaciones Lens de las 8 consultas y construye **3 Dashboards interactivos**:

| Dashboard | Contenido | URL Directa |
|---|---|---|
| **Dashboard General (Q1 a Q8)** | Vista consolidada con las 8 consultas y controles globales | http://localhost:5601/app/dashboards#/view/dash-general-tarea3 |
| **Dashboard 1: Equipos (Q1, Q2, Q3, Q7)** | Estadísticas, goles, puntos, rendimiento y ranking ofensivo | http://localhost:5601/app/dashboards#/view/dash-equipos |
| **Dashboard 2: Liga y Partidos (Q4, Q5, Q6, Q8)** | Distribución de resultados, promedio de goles, períodos y goleadas | http://localhost:5601/app/dashboards#/view/dash-liga-partidos |

#### Cómo Probar los Filtros Interactivos en Kibana
1. Abre cualquiera de los enlaces anteriores en tu navegador.
2. En la barra superior de controles del Dashboard, selecciona una **Temporada** (ej. `2024`), un **Equipo** (ej. `Colo Colo`) o un **Período / Año** y haz clic en aplicar/actualizar.
3. Verifica que todos los gráficos aplicables se actualizan automáticamente al subconjunto seleccionado (por ejemplo, en `dash-equipos` o `dash-general-tarea3`, Q1, Q2, Q3, Q7 y Q8 mostrarán únicamente los registros del equipo y temporada seleccionados).

### Paso 5: Validar Consistencia Spark vs. Elasticsearch/Kibana e Idempotencia

Ejecuta el script de validación integral para verificar mappings, coincidencia exacta de las 8 consultas, consistencia bajo filtros e idempotencia ante una segunda indexación (`0` duplicados):

```bash
# Validación completa (incluye segunda ejecución en vivo de spark_processor):
python validate_tarea3.py --test-reindex

# O solo verificación de estado actual sin re-indexar:
python validate_tarea3.py
```

---

## 🎬 Guión Sugerido para el Video de Demostración (Tarea 3)

La entrega de la Tarea 3 evalúa el funcionamiento completo del flujo y la consistencia visual. Estructura recomendada (6–8 minutos):

1. **Arquitectura y Contenedores (`docker compose ps`)**: Mostrar MongoDB, Scraper, Elasticsearch y Kibana corriendo, explicando cómo se hereda el scraper y procesamiento Spark de la Tarea 2.
2. **Ejecución de Spark + Indexación en Elasticsearch (`docker compose run --rm spark_processor`)**: Mostrar los logs de limpieza RDD, las 8 consultas analíticas y la tabla de indexación en Elasticsearch (destacando el `_id` determinista y la segunda corrida con `0` nuevos / `actualizados` sin duplicar datos).
3. **Exploración de Dashboards en Kibana (`http://localhost:5601`)**:
   - Recorrer **Dashboard 1 (Equipos)** y **Dashboard 2 (Liga y Partidos)** o el **Dashboard General**, señalando explícitamente cada una de las **8 consultas (Q1 a Q8)**.
   - Aplicar filtros en vivo por **`temporada`** (ej. `2024`) y **`equipo`** (ej. `Colo Colo` o `Universidad de Chile`), mostrando cómo se recalculan los gráficos y tablas.
4. **Validación de Consistencia (`python validate_tarea3.py`)**: Mostrar en terminal la tabla comparativa donde los totales de Spark en MongoDB coinciden exactamente con los resultados indexados en Elasticsearch/Kibana.

---

## 🔄 Funcionalidad Heredada de Tareas Anteriores

### Tarea 2 — Experimentos de Escalamiento (MongoDB y Spark)
Para reproducir los experimentos de volumen ($N, N/2, N/4$) y paralelismo ($1, 2, 4$ particiones) de la Tarea 2 sin alterar la configuración base:
```bash
docker compose run --rm -e RUN_EXPERIMENTS=true spark_processor
```
El informe técnico en LaTeX de la Tarea 2 se encuentra en [`informe/informe_tarea2.tex`](file:///c:/Users/andre/tarea-1-cache-distribuido/informe/informe_tarea2.tex).

### Tarea 1 — Plataforma de Caché Distribuido (Redis)
Los servicios de la Tarea 1 (`redis`, `cache_service`, `metrics_service`, `traffic_generator`) se mantienen disponibles bajo el perfil `tarea1`:
```bash
docker compose --profile tarea1 up --build
```

---

## 🛠️ Solución de Problemas Frecuentes

1. **Elasticsearch no inicia o se reinicia por falta de memoria:**
   Asegúrate de tener Docker Desktop con suficiente memoria asignada en WSL2/Settings (mínimo 4 GB). El heap de Elasticsearch está ajustado a `-Xms512m -Xmx512m` para ejecutarse cómodamente en laptops.
2. **Los gráficos en Kibana aparecen vacíos tras levantar los servicios:**
   Verifica que ejecutaste `docker compose run --rm spark_processor` antes o después de `kibana_setup` y recarga el Dashboard en Kibana. Comprueba también que MongoDB tenga datos (`curl http://localhost:8001/api/stats`).
3. **Reiniciar Elasticsearch y Kibana desde cero:**
   ```bash
   docker compose down -v
   docker compose up -d --build mongodb scraper_service elasticsearch kibana
   python run_scraper.py --seed
   docker compose run --rm --build spark_processor
   docker compose up --build kibana_setup
   ```

---

## 📁 Estructura del Repositorio

```text
.
├── docker-compose.yml              # Orquestación Docker (MongoDB, Scraper, Spark, ELK, Tarea 1)
├── run_scraper.py                  # Orquestador de recolección hacia MongoDB
├── validate_tarea3.py              # Script de validación (Mappings, Spark vs ES, 0 duplicados, Kibana)
├── mongo_init/
│   └── init.js                     # Índices iniciales en MongoDB
├── scraper_service/
│   ├── Dockerfile
│   ├── main.py                     # API FastAPI (/scrape_and_store, /stats, /partidos, /spark_results)
│   ├── scraper.py                  # Scraper multi-temporada Soccerway
│   ├── seed_data.py                # Generador determinista de respaldo
│   └── requirements.txt
├── spark_processor/
│   ├── Dockerfile                  # PySpark 3.5 + OpenJDK 21
│   ├── main.py                     # Pipeline RDD + indexación Elasticsearch + experimentos opcionales
│   ├── cleaning.py                 # Limpieza, normalización y contribuciones RDD
│   ├── queries.py                  # 8 consultas analíticas globales (Tarea 2)
│   ├── es_queries.py               # Preparación dimensional de Q1..Q8 para Elasticsearch (Tarea 3)
│   ├── es_indexer.py               # Mappings y escritura distribuida _bulk con _id determinista
│   ├── experiments.py              # Experimentos de escalamiento (Tarea 2)
│   ├── seed_data.py                # Respaldo independiente
│   └── requirements.txt
├── kibana_setup/
│   ├── Dockerfile
│   ├── setup_kibana.py             # Creación automática de Data Views, Visualizaciones Lens y Dashboards
│   └── requirements.txt
├── informe/
│   └── informe_tarea2.tex          # Informe técnico en LaTeX (Tarea 2)
├── cache_service/                  # Caché distribuido (Tarea 1)
├── metrics_service/                # Métricas (Tarea 1)
├── traffic_generator/              # Generador de tráfico (Tarea 1)
└── redis_config/                   # Configuración Redis (Tarea 1)
```

---

## 👥 Autores y Repositorio

- **Curso**: Sistemas Distribuidos 2026-1 — Universidad Diego Portales
- **Rama Tarea 3**: `tarea-3`
