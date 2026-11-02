# Tarea 2 - Procesamiento Distribuido de Datos: Fútbol Chileno con Apache Spark y MongoDB

Este proyecto extiende la plataforma de fútbol chileno desarrollada en la Tarea 1 hacia un flujo de **procesamiento distribuido por lotes (batch processing)**. Integra recolección masiva desde Soccerway, almacenamiento persistente en **MongoDB** con deduplicación y análisis distribuido con **Apache Spark (PySpark RDD)**.

---

## 🏗️ Arquitectura del Sistema

```
                  ┌──────────────────────┐
                  │      Soccerway       │
                  │  (cl.soccerway.com)  │
                  └──────────┬───────────┘
                             │
                      [HTTP Scraping]
                             │
                             ▼
                  ┌──────────────────────┐
                  │   scraper_service    │
                  │   (FastAPI / 8001)   │
                  └──────────┬───────────┘
                             │
                     [Ingesta Masiva]
                     [Deduplicación]
                             │
                             ▼
                  ┌──────────────────────┐
                  │       MongoDB        │
                  │   (Puerto: 27017)    │
                  │ Colección: partidos  │
                  └──────────┬───────────┘
                             │
                     [Lectura Masiva]
                             │
                             ▼
                  ┌──────────────────────┐
                  │   spark_processor    │
                  │ (PySpark RDD Batch)  │
                  │                      │
                  │  1. Limpieza RDD     │
                  │  2. Contribuciones   │
                  │  3. 8 Consultas      │
                  │  4. Experimentos     │
                  └──────────┬───────────┘
                             │
                    [Salida Agregada]
                             │
                             ▼
                  ┌──────────────────────┐
                  │       MongoDB        │
                  │ Colecciones:         │
                  │  - resultados_spark  │
                  │  - resultados_exp... │
                  └──────────────────────┘
```

---

## 📦 Componentes Principales

1. **MongoDB (`mongodb`)**:
   - Capa de almacenamiento primario persistente (volumen `mongo_data`).
   - Colección `partidos`: Datos crudos con índice único compuesto `(fecha, equipo_local, equipo_visitante, temporada)` para deduplicación idempotente.
   - Colección `resultados_spark`: Almacena los resultados agregados calculados por Spark de forma independiente.
   - Colección `resultados_experimentos`: Guarda las métricas de rendimiento y tablas consolidadas.

2. **Scraper Service (`scraper_service`)**:
   - Navegación automatizada a través de múltiples temporadas históricas (2016–2024) de la Primera División de Chile.
   - Parser estructurado con BeautifulSoup y manejo de rate limiting.
   - Generador de datos sintéticos de respaldo (`seed_data.py`) para entornos sin conectividad externa.
   - Endpoints `/api/scrape_and_store`, `/api/stats` y `/api/partidos`.

3. **Spark Processor (`spark_processor`)**:
   - Procesador distribuido basado en PySpark 3.5 sobre RDDs de bajo nivel (`map`, `filter`, `flatMap`, `reduceByKey`, `sortBy`, `take`).
   - Pipeline de limpieza en 6 etapas con reporte de métricas antes y después.
   - Transformación de partidos en pares clave-valor de contribuciones por equipo (`flatMap`).
   - Caching en memoria RAM (`rdd.cache()`) para evitar re-cómputo del DAG.
   - Ejecución de las 8 consultas analíticas obligatorias.
   - Batería de experimentos de escalamiento (Volumen y Paralelismo).

---

## 📋 Requisitos

- [Docker](https://www.docker.com/) y Docker Compose (v2 o superior)
- Python 3.10+ (opcional, para orquestar con `run_scraper.py` en local)
- Git

---

## 🚀 Despliegue y Ejecución Rápida

### 1. Clonar el Repositorio

```bash
git clone https://gitlab.com/andres.labra/tarea-1-cache-distribuido.git
cd tarea-1-cache-distribuido
```

### 2. Construir e Iniciar Infraestructura Base (MongoDB y Scraper)

```bash
docker compose up -d mongodb scraper_service
```

Verificar que MongoDB y el Scraper estén listos:
```bash
docker compose ps
```

### 3. Ingesta de Datos (Mínimo 1.000 Partidos)

Puedes ejecutar la recolección directamente llamando al servicio o mediante el script orquestador:

**Opción A: Vía script orquestador (recomendada)**
```bash
# Modo automático con seed realista (garantiza >1.000 partidos de inmediato)
python run_scraper.py --seed

# O modo scraping en vivo contra Soccerway:
python run_scraper.py
```

**Opción B: Vía llamada HTTP directa a la API**
```bash
curl -X POST "http://localhost:8001/api/scrape_and_store?use_seed=true"
```

Verificar estadísticas en MongoDB:
```bash
curl http://localhost:8001/api/stats
```

### 4. Ejecutar el Procesador Spark

Una vez que MongoDB tiene los datos cargados, ejecuta el contenedor de Spark:

```bash
docker compose run --rm spark_processor
```

El procesador realizará automáticamente:
1. Validación contra el caso de prueba de referencia (cálculo manual).
2. Medición de lectura masiva de MongoDB (3 repeticiones).
3. Limpieza distribuida con reporte de descartes y duplicados.
4. Ejecución y presentación de las **8 consultas analíticas**.
5. Persistencia de los resultados en la colección `resultados_spark`.
6. Medición de rendimiento MongoDB (escritura y lectura masiva).
7. **Experimento 1**: Escalamiento por Volumen ($N$, $N/2$, $N/4$).
8. **Experimento 2**: Escalamiento por Paralelismo (1, 2 y 4 Particiones).
9. Impresión de tablas consolidadas en consola y guardado en `resultados_experimentos.json`.

---

## 🔍 Detalle de las 8 Consultas Analíticas (Spark RDD)

| Consulta | Descripción | Operaciones RDD Utilizadas |
|---|---|---|
| **Q1** | **Estadísticas por equipo**: PJ, Victorias, Empates y Derrotas | `map` $\to$ `reduceByKey` |
| **Q2** | **Goles por equipo**: Goles a favor (GF), Goles en contra (GC) y Diferencia | `map` $\to$ `reduceByKey` $\to$ `mapValues` |
| **Q3** | **Puntos y rendimiento**: Puntos acumulados, % Victorias y Promedio pts/partido | `map` $\to$ `reduceByKey` $\to$ `mapValues` |
| **Q4** | **Distribución de resultados**: % Victorias locales, visitantes y empates | `map` $\to$ `reduce` |
| **Q5** | **Promedio de goles**: Goles promedio por partido en el dataset | `map` $\to$ `reduce` |
| **Q6** | **Partidos por período**: Encuentros por temporada, año y mes | `map` $\to$ `reduceByKey` |
| **Q7** | **Rendimiento ofensivo**: Ranking de equipos ordenados por goles anotados | `map` $\to$ `reduceByKey` $\to$ `sortBy(desc)` |
| **Q8** | **Partidos con más goles**: Encuentros históricos con mayor cantidad de goles | `map` $\to$ `sortBy(desc)` $\to$ `take(20)` |

---

## ⚙️ Reglas de Limpieza y Transformación

1. **Validación de campos**: Se descartan registros que carezcan de equipo local, visitante o temporada.
2. **Normalización de nombres**: Mapeo canónico para variaciones ortográficas (ej. *"U. de Chile"*, *"Univ. de Chile"* $\to$ *"Universidad de Chile"*).
3. **Deduplicación distribuida**: Agrupación por clave única `{fecha}|{local}|{visitante}|{temporada}` mediante `reduceByKey`.
4. **Validación de resultados**: Se verifica que los goles de partidos finalizados sean numéricos y $\ge 0$.
5. **Filtrado de estado**: Se separan los encuentros con resultado definitivo (`estado == "FT"`) de los pendientes o suspendidos.
6. **Modelado de contribuciones**: Cada partido finalizado se transforma con `flatMap` en dos registros independientes con métricas asignadas ($GF, GC, Resultado, Puntos$).
7. **Gestión de Memoria (`cache`)**: Se aplica `rdd.cache()` a los RDDs limpios para evitar que cada una de las 8 consultas re-ejecute el grafo DAG de transformaciones o re-lea desde MongoDB.

---

## 📊 Metodología Experimental y Preguntas del Informe

### 1. Estrategia de Ingesta e Índices en MongoDB
Se utilizó `bulk_write` con operaciones `UpdateOne` y `upsert=True` asociadas al índice único compuesto. Esto permite re-ejecutar la recolección sin duplicados y reduce el overhead de red al enviar lotes de documentos.

### 2. Gestión de Memoria en Spark (`cache` / `persist`)
Al ejecutar 8 consultas consecutivas sobre el mismo conjunto, el RDD limpio y el RDD de contribuciones se persisten en memoria con `rdd.cache()`. La primera acción materializa el dataset en la memoria de los ejecutores, y las consultas posteriores leen directo desde RAM sin re-evaluar el DAG ni consultar a MongoDB.

### 3. Mecanismo de Submuestreo
Para los volúmenes $N/2$ y $N/4$ en el Experimento 1, el submuestreo se evaluó en memoria en Spark manteniendo la configuración de partición fija para aislar el tiempo de procesamiento computacional.

### 4. Aislamiento de Métricas de Tiempo
Se delimitaron estrictamente los cronómetros antes y después de cada acción de Spark (`collect()`, `reduce()`, `take()`). El tiempo de transferencia E/S de red (lectura desde MongoDB) se midió de forma independiente antes de inicializar las transformaciones.

---

## 🔄 Servicios Heredados de Tarea 1

Los servicios de la Tarea 1 (`redis`, `cache_service`, `metrics_service`, `traffic_generator`) se mantienen completamente disponibles bajo el perfil de Docker `tarea1`:

```bash
# Levantar el entorno de la Tarea 1 (Caché distribuido con Redis)
docker compose --profile tarea1 up --build
```

---

## 📁 Estructura del Repositorio

```
.
├── docker-compose.yml          # Definición de servicios (MongoDB, Scraper, Spark, Tarea 1)
├── run_scraper.py              # Script orquestador para recolección de partidos
├── mongo_init/
│   └── init.js                 # Script de inicialización de índices en MongoDB
├── scraper_service/
│   ├── Dockerfile
│   ├── main.py                 # API de recolección y persistencia en MongoDB
│   ├── scraper.py              # Lógica de scraping multi-temporada de Soccerway
│   ├── seed_data.py            # Generador de datos sintéticos realistas de respaldo
│   └── requirements.txt
├── spark_processor/
│   ├── Dockerfile              # Contenedor Spark con Python 3.11 y OpenJDK 17
│   ├── main.py                 # Orquestador del pipeline Spark y validaciones
│   ├── cleaning.py             # Limpieza, normalización y contribuciones RDD
│   ├── queries.py              # Implementación de las 8 consultas analíticas
│   ├── experiments.py          # Batería experimental de volumen y paralelismo
│   ├── seed_data.py            # Respaldo para ejecuciones independientes
│   └── requirements.txt
├── cache_service/              # Servicio de Caché (Tarea 1)
├── metrics_service/            # Servicio de Métricas (Tarea 1)
├── traffic_generator/          # Generador de Tráfico (Tarea 1)
└── redis_config/               # Configuración Redis (Tarea 1)
```

---

## 👥 Autores y Repositorio

- **Repositorio GitLab**: [https://gitlab.com/andres.labra/tarea-1-cache-distribuido](https://gitlab.com/andres.labra/tarea-1-cache-distribuido)
- **Curso**: Sistemas Distribuidos 2026-1
