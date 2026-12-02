# Plataforma Distribuida de Análisis y Visualización del Fútbol Chileno

Plataforma modular contenerizada para la recolección, almacenamiento persistente, procesamiento distribuido por lotes (*batch processing*), indexación analítica y visualización interactiva de estadísticas históricas de la Primera División del fútbol profesional chileno, utilizando **FastAPI**, **MongoDB**, **Apache Spark (PySpark RDD)**, **Elasticsearch 8.15** y **Kibana 8.15**.

---

## 🏗️ Arquitectura del Sistema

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
│  (Puerto 5601)   │     │      (Puerto 9200)      │Bulk │  1. Limpieza Distribuida RDD   │
│                  │     │  8 Índices (futbol_q*)  │_id  │  2. Modelado de Contribuciones │
│ - Data Views     │     │  Mappings Explícitos    │     │  3. 8 Consultas Analíticas     │
│ - 3 Dashboards   │     └─────────────────────────┘     │  4. Indexación Distribuida     │
│ - Filtros        │                                     └────────────────────────────────┘
└────────▲─────────┘
         │ API Saved Objects
┌────────┴─────────┐
│   kibana_setup   │
└──────────────────┘
```

### Componentes Principales
1. **`scraper_service` (FastAPI)**: Recolecta encuentros históricos desde Soccerway (con soporte de datos sintéticos realistas de respaldo mediante `seed_data.py`) e inserta en lote en MongoDB con deduplicación automática (`bulk_write` + `upsert`).
2. **`mongodb` (MongoDB 7)**: Almacenamiento persistente primario. Separa estrictamente la colección de registros originales (`partidos`, protegida por índice único compuesto) de las colecciones de salidas analíticas (`resultados_spark`, `resultados_indexacion_es`).
3. **`spark_processor` (PySpark 3.5 + OpenJDK 21)**: Ejecuta limpieza, normalización de nombres de clubes, deduplicación distribuida y modelado de contribuciones por equipo mediante primitivas RDD (`filter`, `map`, `flatMap`, `reduceByKey`, `sortBy`), calculando 8 consultas analíticas y transfiriéndolas a Elasticsearch.
4. **`elasticsearch` (Elasticsearch 8.15)**: Almacena los resultados analíticos en 8 índices especializados con *mappings* explícitos y control de duplicados mediante identificadores deterministas (`_id`).
5. **`kibana` + `kibana_setup` (Kibana 8.15)**: Aprovisiona automáticamente vía API REST las *Data Views*, 13 visualizaciones *Lens* y 3 *Dashboards* interactivos con filtros dinámicos.

---

## 🔍 Consultas Analíticas e Índices en Elasticsearch

El motor de procesamiento calcula ocho análisis estadísticos y los indexa con granularidad dimensional (`equipo`, `temporada`, `competicion`, `anio`, `periodo_mes`) para permitir filtrado dinámico en Kibana sin alterar los totales globales. Cada documento utiliza un **`_id` determinista**, de modo que ejecuciones sucesivas actualizan (`updated`) los registros vía `_bulk` sin producir duplicados.

| Índice Elasticsearch | Análisis | Granularidad | Dimensiones de Filtro | Campos Métricos | `_id` Determinista |
|---|---|---|---|---|---|
| `futbol_q1_estadisticas` | **Q1 — Estadísticas por equipo** | `(equipo, temporada, competicion)` | `equipo`, `temporada`, `competicion` | `PJ`, `victorias`, `empates`, `derrotas` | `q1_{temp}_{comp}_{equipo}` |
| `futbol_q2_goles` | **Q2 — Goles por equipo** | `(equipo, temporada, competicion)` | `equipo`, `temporada`, `competicion` | `GF`, `GC`, `diferencia` | `q2_{temp}_{comp}_{equipo}` |
| `futbol_q3_rendimiento` | **Q3 — Puntos y rendimiento** | `(equipo, temporada, competicion)` | `equipo`, `temporada`, `competicion` | `puntos_acumulados`, `PJ`, `victorias`, `porcentaje_victorias`, `promedio_puntos_por_partido` | `q3_{temp}_{comp}_{equipo}` |
| `futbol_q4_distribucion` | **Q4 — Distribución de resultados** | `(temporada, competicion, tipo_resultado)` | `temporada`, `competicion`, `tipo_resultado` | `partidos`, `total_temporada`, `porcentaje_temporada` | `q4_{temp}_{comp}_{tipo}` |
| `futbol_q5_promedio_goles` | **Q5 — Promedio de goles** | `(temporada, competicion)` | `temporada`, `competicion` | `total_goles`, `partidos`, `promedio_goles_por_partido` | `q5_{temp}_{comp}` |
| `futbol_q6_partidos_periodo` | **Q6 — Partidos por período** | `(periodo_mes, anio, temporada, competicion)` | `temporada`, `anio`, `periodo_mes`, `competicion` | `partidos`, `fecha_periodo` | `q6_{temp}_{comp}_{periodo}` |
| `futbol_q7_ofensivo` | **Q7 — Rendimiento ofensivo** | `(equipo, temporada, competicion)` | `equipo`, `temporada`, `competicion` | `goles_a_favor`, `PJ`, `promedio_goles_equipo`, `posicion_temporada` | `q7_{temp}_{comp}_{equipo}` |
| `futbol_q8_mas_goles` | **Q8 — Partidos con más goles** | Partido finalizado | `temporada`, `anio`, `equipo` (`[local, visita]`), `competicion` | `partido_resumen`, `equipo_local`, `equipo_visitante`, `goles_local`, `goles_visitante`, `total_goles`, `marcador`, `es_top20_global` | `q8_{temp}_{fecha}_{local}_vs_{visita}` |

---

## 📋 Requisitos Previos

- [Docker Desktop](https://www.docker.com/) o Docker Engine con Docker Compose v2+ iniciado (se recomienda al menos 4 GB de RAM disponible para los contenedores).
- Python 3.10+ con `requests` (`pip install requests`) en caso de ejecutar los scripts auxiliares desde la máquina anfitriona (`run_scraper.py` y `validate_tarea3.py`).
- Puertos locales disponibles: `27017` (MongoDB), `8001` (Scraper API), `9200` (Elasticsearch) y `5601` (Kibana).

---

## 🚀 Instalación y Ejecución

### 1. Levantar los Servicios Base (MongoDB, Scraper, Elasticsearch y Kibana)

```bash
docker compose up -d --build mongodb scraper_service elasticsearch kibana
```

Verificar que los contenedores estén activos y saludables (`healthy` / `running`):
```bash
docker compose ps
```

### 2. Poblar la Base de Datos en MongoDB

Si el volumen de MongoDB está vacío en la primera ejecución, recolectar o generar los registros de partidos:

```bash
# Carga rápida garantizada con dataset realista de respaldo (1.200 partidos):
python run_scraper.py --seed

# O recolección directa mediante scraping web:
python run_scraper.py

# Alternativa sin Python local usando cURL:
curl -X POST "http://localhost:8001/api/scrape_and_store?use_seed=true"
```

### 3. Procesar con Apache Spark e Indexar en Elasticsearch

```bash
docker compose run --rm --build spark_processor
```

Este proceso ejecuta el pipeline RDD de validación y limpieza, calcula las 8 consultas analíticas, persiste un respaldo en MongoDB (`resultados_spark`) e indexa de forma distribuida (`mapPartitions` + `_bulk`) los resultados en los 8 índices de Elasticsearch.

### 4. Aprovisionar Data Views y Dashboards en Kibana

```bash
docker compose up --build kibana_setup
```

Una vez finalizado, los dashboards interactivos quedan listos en el navegador:

| Dashboard | Descripción | Enlace Local |
|---|---|---|
| **Vista General Consolidada (Q1 a Q8)** | Panorama completo con las 8 consultas y filtros globales | http://localhost:5601/app/dashboards#/view/dash-general-tarea3 |
| **Rendimiento y Goles por Equipo (Q1, Q2, Q3, Q7)** | Estadísticas de partidos, diferencia de goles, puntos y ranking ofensivo | http://localhost:5601/app/dashboards#/view/dash-equipos |
| **Liga, Promedios, Períodos y Goleadas (Q4, Q5, Q6, Q8)** | Distribución local/visita/empate, promedio de goles, serie mensual y top goleadas | http://localhost:5601/app/dashboards#/view/dash-liga-partidos |

En la barra superior de cada dashboard se incluyen selectores desplegables (`Temporada`, `Equipo`, `Competición`, `Año`, `Período`) que filtran dinámicamente las visualizaciones.

### 5. Verificación de Integridad y Consistencia

El repositorio incluye un script automatizado que comprueba *mappings*, consistencia matemática exacta entre Spark y Elasticsearch/Kibana, ausencia de duplicados ante re-indexaciones y disponibilidad de objetos en Kibana:

```bash
# Verificación rápida del estado actual:
python validate_tarea3.py

# Verificación completa incluyendo prueba de re-indexación idempotente:
python validate_tarea3.py --test-reindex
```

---

## ⚙️ Módulos Opcionales

### Benchmarks de Rendimiento (MongoDB y Escalamiento Spark)
Para ejecutar las pruebas de rendimiento de lectura/escritura en MongoDB y escalamiento por volumen y particiones en Spark:
```bash
docker compose run --rm -e RUN_EXPERIMENTS=true spark_processor
```

### Capa de Caché Distribuido con Redis
El sistema cuenta además con un módulo opcional de API intermedia con caché Redis, políticas de remoción configurables, recolector de métricas y generador de tráfico sintético (distribuciones Uniforme y Zipf):
```bash
docker compose --profile tarea1 up --build
```

---

## 🛠️ Solución de Problemas Frecuentes

1. **Elasticsearch se detiene al iniciar por memoria insuficiente:**
   Verifica que Docker Desktop tenga asignados al menos 4 GB de RAM. El heap de la JVM de Elasticsearch ya viene preconfigurado de forma liviana (`-Xms512m -Xmx512m`).
2. **Paneles sin datos en Kibana:**
   Asegúrate de haber ejecutado `spark_processor` después de cargar los partidos en MongoDB (`curl http://localhost:8001/api/stats`) y recarga la vista del dashboard.
3. **Reiniciar todo el entorno y volúmenes desde cero:**
   ```bash
   docker compose down -v
   docker compose up -d --build mongodb scraper_service elasticsearch kibana
   python run_scraper.py --seed
   docker compose run --rm --build spark_processor
   docker compose up --build kibana_setup
   ```

---

## 📁 Estructura del Proyecto

```text
.
├── docker-compose.yml              # Orquestación de servicios Docker
├── run_scraper.py                  # Cliente CLI para ingesta de partidos en MongoDB
├── validate_tarea3.py              # Validación automatizada de índices, consistencia y dashboards
├── mongo_init/
│   └── init.js                     # Creación de colecciones e índices únicos en MongoDB
├── scraper_service/
│   ├── Dockerfile
│   ├── main.py                     # API FastAPI de extracción y consulta de datos
│   ├── scraper.py                  # Extractor multi-temporada desde Soccerway
│   ├── seed_data.py                # Generador determinista de datos de respaldo
│   └── requirements.txt
├── spark_processor/
│   ├── Dockerfile                  # Contenedor PySpark 3.5 + OpenJDK 21
│   ├── main.py                     # Orquestador del procesamiento distribuido e indexación
│   ├── cleaning.py                 # Limpieza, normalización y modelado de contribuciones RDD
│   ├── queries.py                  # Consultas analíticas agregadas sobre RDDs
│   ├── es_queries.py               # Preparación dimensional de resultados para Elasticsearch
│   ├── es_indexer.py               # Definición de mappings y carga distribuida vía _bulk
│   ├── experiments.py              # Suite opcional de benchmarks de volumen y paralelismo
│   ├── seed_data.py                # Respaldo auxiliar de datos
│   └── requirements.txt
├── kibana_setup/
│   ├── Dockerfile
│   ├── setup_kibana.py             # Aprovisionamiento automático de Data Views y Dashboards
│   └── requirements.txt
├── cache_service/                  # Microservicio opcional de caché con Redis
├── metrics_service/                # Microservicio de métricas de latencia y hit/miss
├── traffic_generator/              # Generador de carga sintética (Uniforme / Zipf)
└── redis_config/                   # Configuración de memoria y políticas de Redis
```

---

## 👤 Autor

- **Andrés Labra**
